"""Tool declarations retain their adopted response through real carriers."""

import asyncio
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_tool)
from solaris_agent.storage.journal import MAX_RECORD_BYTES

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, observe_child)
from . import test_parallel_tools as parallel
from .test_tools import ScriptProtocol, text_result, tool_result


def response(*calls, text='汉🙂"\\\ntail'):
    """Adjacent and empty blocks must survive without normalization."""
    return {**tool_result(*calls), "text": text, "blocks": [
        {"type": "reasoning", "text": "why🙂"},
        {"type": "text", "text": ""},
        {"type": "text", "text": text[:2]},
        {"type": "reasoning", "text": ""},
        {"type": "reasoning", "text": "then"},
        {"type": "text", "text": text[2:]}]}


class ToolResponseMessageTests(unittest.IsolatedAsyncioTestCase):
    _channel = parallel.ParallelToolTests._channel

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-tool-response-")
        self.servers = []
        self.accesses = []
        self.executed = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def create(self, protocol, channel, *, execute=None, directory=None,
               session_id=None):
        def run(context):
            self.executed.append(context)
            return {"index": context["arguments"]["index"]}

        def authorize(access):
            self.accesses.append(copy.deepcopy(access))
            return True

        tool = define_tool(name="work", description="Work.",
                           parameters=parallel.INDEX_SCHEMA, execute=execute or run)
        server = create_agent_server(
            data_dir=directory or Path(self.temp.name) / str(uuid4()),
            channels=[channel], registered_tools=[tool], providers=[PROVIDER],
            protocol=protocol, authorize=authorize,
            resolve_credential=lambda *_: "secret")
        self.servers.append(server)
        return server.create_session(channel=channel.name, principal=PRINCIPAL,
                                     session_id=session_id or str(uuid4()))

    def rows(self, session):
        return [json.loads(line) for line in
                session._journal.path.read_text(encoding="utf-8").splitlines()]

    def declarations(self, session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("message:") and value.get("toolCalls")}

    def assert_declaration(self, session, event):
        [pair] = [(key, value) for key, value in self.declarations(session).items()
                  if value["toolCalls"][0]["name"] == event["toolCalls"][0]["name"]]
        key, message = pair
        self.assertEqual(message["content"], event["text"])
        self.assertEqual(message["blocks"], event["blocks"])
        request = session._journal.records["request:" + message["responseRef"]]
        self.assertEqual(request["result"], {
            "text": message["content"], "blocks": message["blocks"],
            "stop": event["stop"]})
        self.assertIsNot(message["blocks"], request["result"]["blocks"])
        self.assertIsNot(message["blocks"][0], request["result"]["blocks"][0])
        self.assertEqual(message["turnId"], request["owner"]["turnId"])
        self.assertEqual(key.split(":")[1],
                         request["historySource"]["conversationId"])
        for declared, original in zip(message["toolCalls"], event["toolCalls"]):
            self.assertEqual({k: v for k, v in declared.items() if k != "callRef"},
                             original)
            call = session._journal.records["call:" + declared["callRef"]]
            self.assertEqual(call["rawArguments"], original["arguments"])
        [row] = [row for row in self.rows(session)
                 if any(change["id"] == key for change in row["changes"])]
        physical = next(change["value"] for change in row["changes"]
                        if change["id"] == key)
        self.assertNotIn("content", physical)
        self.assertNotIn("blocks", physical)
        self.assertEqual(physical, {k: v for k, v in message.items()
                                    if k not in ("content", "blocks")})
        return message, row

    def assert_wire(self, messages, event):
        [declaration] = [message for message in messages
                         if message.get("toolCalls")
                         and message.get("content") == event["text"]]
        self.assertEqual(declaration["blocks"], event["blocks"])
        self.assertEqual([{k: value for k, value in call.items() if k != "callRef"}
                          for call in declaration["toolCalls"]], event["toolCalls"])
        receipts = [message for message in messages if message["role"] == "tool"]
        self.assertEqual([message["callId"] for message in receipts],
                         [call["id"] for call in event["toolCalls"]])
        self.assertEqual([message["callRef"] for message in receipts],
                         [call["callRef"] for call in declaration["toolCalls"]])

    async def test_main_workflow_loop_logical_physical_wire_and_cold(self):
        for kind in ("interactive", "workflow", "loop"):
            with self.subTest(kind=kind):
                self.executed.clear()
                self.accesses.clear()
                event = response(("work", '{"index":0}'))
                if kind == "interactive":
                    finish = text_result("done")
                    expected = "done"
                else:
                    finish = response(("end", '{"answer":"done"}'), text="end text")
                    expected = {"answer": "done"}
                protocol = ScriptProtocol([event, finish])
                limits = {"maxToolCalls": 2}
                if kind != "interactive":
                    limits["maxModelCalls"] = 2
                channel = self._channel(kind, limits)
                session = self.create(protocol, channel)
                self.assertEqual(await (await session.submit(
                    request_id="r1", content="go")).wait(),
                    {"status": "completed", "output": expected})
                declaration, _ = self.assert_declaration(session, event)
                if kind != "interactive":
                    self.assert_declaration(session, finish)
                self.assert_wire(protocol.requests[1]["payload"]["messages"], event)
                self.assertEqual(protocol.calls, 2)
                self.assertEqual(len(self.executed), 1)
                self.assertEqual([access["tool"]["name"] for access in self.accesses
                                  if access["action"] == "execute" and "tool" in access],
                                 ["work"] if kind == "interactive" else ["work", "end"])
                saved = copy.deepcopy(session._journal.records)
                before = session._journal.path.read_bytes()
                directory = session._journal.path.parent.parent
                await self.servers[-1].close()
                cold_protocol = ScriptProtocol([])
                cold = self.create(cold_protocol, channel, directory=directory,
                                   session_id=session.session_id)
                self.assertEqual(cold._journal.records, saved)
                self.assertEqual(cold.response(declaration["responseRef"])["blocks"],
                                 event["blocks"])
                if kind == "interactive":
                    [message] = [message for message in cold.messages()["messages"]
                                 if message.get("responseRef") == declaration["responseRef"]]
                    self.assertEqual(message["content"], event["text"])
                    self.assertEqual(message["blocks"], event["blocks"])
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(cold._journal.path.read_bytes(), before)

    async def test_child_uses_its_own_adopted_response(self):
        event = response(("work", '{"index":1}'))
        finish = response(("end", '{"answer":"child done"}'), text="child end")
        parent = Lane([create_call("child"), observe_child(), text_result("done")])
        child = Lane([event, finish])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        delegation = {**DELEGATION, "targets": {"probe": {
            **DELEGATION["targets"]["probe"], "tools": ["work"]}}}
        channel = self._channel("interactive", None, delegation)
        session = self.create(protocol, channel)
        self.assertEqual(await (await session.submit(request_id="r1", content="go")).wait(),
                         {"status": "completed", "output": "done"})
        declaration, _ = self.assert_declaration(session, event)
        self.assert_declaration(session, finish)
        request = session._journal.records["request:" + declaration["responseRef"]]
        self.assertEqual(request["origin"], "child-interactive")
        child_requests = [request for request in protocol.requests
                          if CHILD_MARKER in request["payload"]["messages"][0]["content"]]
        self.assert_wire(child_requests[1]["payload"]["messages"], event)
        self.assertEqual(child.streams, 2)
        self.assertEqual(len(self.executed), 1)
        before = session._journal.path.read_bytes()
        saved = copy.deepcopy(session._journal.records)
        await self.servers[-1].close()
        cold_protocol = ScriptProtocol([])
        cold = self.create(cold_protocol, channel,
                           directory=session._journal.path.parent.parent,
                           session_id=session.session_id)
        self.assertEqual(cold._journal.records, saved)
        self.assertEqual(cold.response(declaration["responseRef"])["blocks"],
                         event["blocks"])
        self.assertEqual(cold_protocol.calls, 0)
        self.assertEqual(cold._journal.path.read_bytes(), before)

    async def test_large_unicode_and_escaped_body_has_one_canonical_artifact(self):
        for text in ('"' * 300000, '汉🙂"\\\n' * 60000):
            with self.subTest(body=text[:4]):
                event = text_result(text)
                event["blocks"] = response(("work", "{}"), text=text)["blocks"]
                protocol = ScriptProtocol([event])
                channel = self._channel("interactive", {"maxToolCalls": 1})
                session = self.create(protocol, channel)
                self.assertEqual(await (await session.submit(
                    request_id="r1", content="go")).wait(),
                    {"status": "completed", "output": text})
                [pair] = [(key, value) for key, value in session._journal.records.items()
                          if key.startswith("message:") and value.get("role") == "assistant"]
                key, message = pair
                self.assertEqual(message["content"], text)
                self.assertEqual(message["blocks"], event["blocks"])
                path = session._journal.path
                self.assertTrue(all(len(line) <= MAX_RECORD_BYTES
                                    for line in path.read_bytes().splitlines(keepends=True)))
                [artifact] = list(path.with_suffix(".artifacts").glob("*.json"))
                self.assertEqual(json.loads(artifact.read_bytes()),
                                 {"blocks": event["blocks"]})
                canonical = [change for row in self.rows(session)
                             for change in row["changes"]
                             if "resultBody" in change["value"]]
                self.assertEqual(len(canonical), 1)
                saved = copy.deepcopy(session._journal.records)
                before = path.read_bytes()
                await self.servers[-1].close()
                cold_protocol = ScriptProtocol([])
                cold = self.create(cold_protocol, channel,
                                   directory=path.parent.parent,
                                   session_id=session.session_id)
                self.assertEqual(cold._journal.records, saved)
                self.assertEqual(cold.response(message["responseRef"])["text"], text)
                [restored] = [value for value in cold.messages()["messages"]
                              if value.get("responseRef") == message["responseRef"]]
                self.assertEqual(restored["blocks"], event["blocks"])
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(path.read_bytes(), before)

    async def test_parallel_declaration_keeps_same_batch_undispatched_positions(self):
        held = parallel.HeldTools(3)
        calls = parallel.ordinary_calls(3)["toolCalls"]
        event = response(*[(call["name"], call["arguments"]) for call in calls])
        protocol = ScriptProtocol([event, text_result("done")])
        session = self.create(protocol, self._channel(
            "interactive", {"maxConcurrentTools": 2, "maxToolCalls": 3}),
            execute=held.execute)
        submission = await session.submit(request_id="r1", content="go")
        for index in (0, 1):
            await asyncio.wait_for(held.started[index].wait(), 1)
        message, row = self.assert_declaration(session, event)
        placeholders = [change["value"] for change in row["changes"]
                        if change["id"].startswith("call:")]
        self.assertEqual([call["callRef"] for call in placeholders],
                         [call["callRef"] for call in message["toolCalls"]])
        self.assertEqual(len(placeholders), 3)
        self.assertTrue(all(call["dispatchStarted"] is False for call in placeholders))
        self.assertEqual(held.peak, 2)
        held.release[1].set()
        await asyncio.wait_for(held.finished[1].wait(), 1)
        self.assertFalse(held.started[2].is_set())
        held.release[0].set()
        await asyncio.wait_for(held.started[2].wait(), 1)
        held.release[2].set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assert_wire(protocol.requests[1]["payload"]["messages"], event)
        self.assertEqual(protocol.calls, 2)
        self.assertEqual(held.order, [0, 1, 2])

    async def test_cancel_and_close_preserve_adopted_declaration_without_late_writes(self):
        for stop in ("cancel", "close"):
            with self.subTest(stop=stop):
                held = parallel.HeldTools(3)
                event = response(("work", '{"index":0}'),
                                 ("work", '{"index":1}'),
                                 ("work", '{"index":2}'))
                protocol = ScriptProtocol([event])
                session = self.create(protocol, self._channel(
                    "interactive", {"maxConcurrentTools": 2}), execute=held.execute)
                submission = await session.submit(request_id="r1", content="go")
                for index in (0, 1):
                    await asyncio.wait_for(held.started[index].wait(), 1)
                message, _ = self.assert_declaration(session, event)
                message = copy.deepcopy(message)
                if stop == "cancel":
                    await session.cancel()
                    self.assertEqual(await submission.wait(), {"status": "cancelled"})
                else:
                    await self.servers[-1].close()
                before = session._journal.path.read_bytes()
                for index in (0, 1):
                    await asyncio.wait_for(held.finished[index].wait(), 1)
                self.assertFalse(held.started[2].is_set())
                self.assertEqual(protocol.calls, 1)
                self.assertEqual(session._journal.path.read_bytes(), before)
                calls = [session._journal.records["call:" + call["callRef"]]
                         for call in message["toolCalls"]]
                self.assertEqual([call["status"] for call in calls],
                                 ["failed", "failed", "not-executed"]
                                 if stop == "cancel" else ["running"] * 3)
                self.assertEqual([call["dispatchStarted"] for call in calls],
                                 [True, True, False])
                self.assertEqual(self.declarations(session)[next(
                    key for key, value in self.declarations(session).items()
                    if value.get("responseRef") == message["responseRef"])], message)

    async def test_declaration_append_rejection_prevents_dispatch(self):
        event = response(("work", '{"index":0}'))
        protocol = ScriptProtocol([event])
        session = self.create(protocol, self._channel(
            "interactive", {"maxConcurrentTools": 2}))
        append = session._journal.append
        rejected = []

        def reject(changes, **kwargs):
            if any(change["id"].startswith("message:")
                   and change["value"].get("toolCalls") for change in changes):
                rejected.append(copy.deepcopy(changes))
                raise ServiceError("storage-failed", 503)
            return append(changes, **kwargs)

        with mock.patch.object(session._journal, "append", side_effect=reject):
            result = await (await session.submit(request_id="r1", content="go")).wait()
        self.assertEqual(result, {"status": "failed", "code": "storage-failed"})
        self.assertEqual(len(rejected), 1)
        self.assertEqual(self.executed, [])
        self.assertEqual(self.declarations(session), {})
        self.assertFalse(any(key.startswith("call:") for key in session._journal.records))
        self.assertEqual(protocol.calls, 1)
        [request] = [value for key, value in session._journal.records.items()
                     if key.startswith("request:")]
        self.assertEqual(request["result"]["blocks"], event["blocks"])

    async def test_unadopted_result_does_not_claim_a_response_reference(self):
        event = response(("work", '{"index":0}'))
        protocol = ScriptProtocol([event, text_result(event["text"])])
        session = self.create(protocol, self._channel(
            "interactive", {"maxToolCalls": 2}))
        record_attempt = session._record_attempt

        def reject(request_id, reference, attempt):
            if attempt["status"] == "succeeded" and attempt.get("toolCalls"):
                return False
            return record_attempt(request_id, reference, attempt)

        with mock.patch.object(session, "_record_attempt", side_effect=reject):
            result = await (await session.submit(request_id="r1", content="go")).wait()
        self.assertEqual(result, {"status": "completed", "output": event["text"]})
        [message] = self.declarations(session).values()
        self.assertEqual(message["content"], "")
        self.assertNotIn("blocks", message)
        self.assertNotIn("responseRef", message)
        requests = [value for key, value in session._journal.records.items()
                    if key.startswith("request:")]
        [unadopted] = [value for value in requests if "result" not in value]
        self.assertEqual([item["role"] for item in unadopted["messages"]],
                         ["system", "user"])
        [followed] = [value for value in requests if "result" in value]
        [declared] = [item for item in followed["messages"] if item.get("toolCalls")]
        self.assertEqual(declared["content"], "")
        self.assertNotIn("responseRef", declared)
        self.assertNotIn("blocks", declared)
        adopted = [value for value in session.messages()["messages"]
                   if value.get("role") == "assistant" and not value.get("toolCalls")]
        self.assertEqual([value["content"] for value in adopted], [event["text"]])
        self.assertTrue(all(value.get("responseRef") for value in adopted))
        self.assertEqual(protocol.calls, 2)

