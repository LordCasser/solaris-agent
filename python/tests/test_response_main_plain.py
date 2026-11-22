"""Main plain answers consume only the actual adopted response at completion."""

import asyncio
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (create_agent_server, define_generation_channel,
                           define_interactive_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.core.conversation.delegation import wait_graph
from solaris_agent.storage.journal import MAX_RECORD_BYTES
from solaris_agent.util import time as time_util

from . import test_compaction_trigger as compact
from . import test_delivery
from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, END_SCHEMA,
                              PARENT_MARKER, Lane, RouterProtocol, create_call)
from .test_steer_admission import ReentrantClock
from .test_tools import ScriptProtocol, tool_result


def response(text, *, stop="stop"):
    return {"type": "result", "text": text, "stop": stop, "blocks": [
        {"type": "reasoning", "text": "why🙂"},
        {"type": "text", "text": ""},
        {"type": "text", "text": text[:2]},
        {"type": "reasoning", "text": ""},
        {"type": "reasoning", "text": "then"},
        {"type": "text", "text": text[2:]}]}


def inline(coroutine):
    """Run a public synchronous admission inside a clock callback."""
    try:
        coroutine.send(None)
    except StopIteration as returned:
        return returned.value
    finally:
        coroutine.close()
    raise AssertionError("unexpected await in synchronous admission")


class MainPlainResponseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-main-response-")
        self.servers = []
        self.previous_clock = time_util.clock()

    async def asyncTearDown(self):
        try:
            for server in reversed(self.servers):
                await server.close()
        finally:
            time_util.use_clock(self.previous_clock)
            self.temp.cleanup()

    def create(self, protocol, *, channel=None, provider=None, tools=(),
               directory=None, session_id=None):
        channel = channel or define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER)
        if provider is None:
            provider = copy.deepcopy(PROVIDER)
            provider["models"][0]["contextTokens"] = 2000000
        server = create_agent_server(
            data_dir=directory or Path(self.temp.name) / str(uuid4()),
            channels=[channel], providers=[provider], registered_tools=tools,
            protocol=protocol, authorize=lambda _: True,
            resolve_credential=lambda *_: "secret")
        self.servers.append(server)
        return server.create_session(channel=channel.name, principal=PRINCIPAL,
                                     session_id=session_id or str(uuid4()))

    def rows(self, session):
        return [json.loads(line) for line in
                session._journal.path.read_text(encoding="utf-8").splitlines()]

    def assert_completion(self, session, request_id, event):
        turn = session._turns[session._inputs[request_id]["turnId"]]
        reference = turn["responseRef"]
        request = session._journal.records["request:" + reference]
        self.assertEqual((turn["status"], turn["output"]),
                         ("completed", event["text"]))
        self.assertEqual(request["owner"], {
            "submissionId": turn["requestId"], "turnId": turn["turnId"],
            "conversationKey": "conversation:main"})
        self.assertEqual(request["result"], {
            field: event[field] for field in ("text", "blocks", "stop")})
        [pair] = [(key, value) for key, value in session._journal.records.items()
                  if key.startswith("message:")
                  and value.get("responseRef") == reference
                  and not value.get("toolCalls")]
        key, message = pair
        self.assertEqual((message["content"], message["blocks"]),
                         (event["text"], event["blocks"]))
        self.assertIsNot(message["blocks"], request["result"]["blocks"])
        for block, canonical in zip(message["blocks"], request["result"]["blocks"]):
            self.assertIsNot(block, canonical)
        self.assertEqual(message["turnId"], turn["turnId"])
        self.assertEqual(key.split(":")[1],
                         request["historySource"]["conversationId"])
        [row] = [row for row in self.rows(session)
                 if any(change["id"] == key for change in row["changes"])]
        values = {change["id"]: change["value"] for change in row["changes"]}
        self.assertEqual(values["turn:" + turn["turnId"]],
                         {k: v for k, v in turn.items() if k != "output"})
        self.assertEqual(values[key], {k: v for k, v in message.items()
                                       if k not in ("content", "blocks")})
        self.assertNotIn("responseRef", session._inputs[request_id])
        return reference, message

    def assert_no_terminal_refs(self, session):
        for row in self.rows(session):
            for change in row["changes"]:
                if change["id"].startswith(("turn:", "input:")):
                    self.assertNotIn("responseRef", change["value"])
                if (change["id"].startswith("message:")
                        and not change["value"].get("toolCalls")):
                    self.assertNotIn("responseRef", change["value"])

    async def test_ordered_blocks_large_body_next_frozen_history_and_cold(self):
        for text in ("", '汉🙂"\\\ntail', '"' * 300000,
                     '汉🙂"\\\n' * 30000):
            with self.subTest(text=text[:8], length=len(text)):
                event = response(text)
                original = copy.deepcopy(event)
                protocol = ScriptProtocol([event, response("next")])
                session = self.create(protocol)
                submitted = await session.submit(request_id="first", content="go")
                self.assertEqual(await submitted.wait(),
                                 {"status": "completed", "output": text})
                reference, message = self.assert_completion(session, "first", event)
                self.assertEqual(event, original)
                self.assertEqual(protocol.calls, 1)
                self.assertEqual(len(self.rows(session)), 6)
                before = session._journal.path.read_bytes()
                self.assertEqual(session.response(reference)["blocks"], event["blocks"])
                self.assertEqual(session.response(reference)["text"], text)
                self.assertEqual(session.find_input("first")["output"], text)
                self.assertIn(message, session.messages()["messages"])
                self.assertEqual(session._journal.path.read_bytes(), before)
                artifacts = list(session._journal.path.with_suffix(
                    ".artifacts").glob("*.json"))
                self.assertEqual(len(artifacts), 1 if len(text) > 8192 else 0)
                if artifacts:
                    self.assertEqual(json.loads(artifacts[0].read_bytes()),
                                     {"blocks": event["blocks"]})
                self.assertEqual(await (await session.submit(
                    request_id="second", content="continue")).wait(),
                    {"status": "completed", "output": "next"})
                [wire] = [value for value in protocol.requests[1]["payload"]["messages"]
                          if value["role"] == "assistant"]
                self.assertEqual((wire["content"], wire["blocks"]),
                                 (text, event["blocks"]))
                [frozen] = [value for key, value in session._journal.records.items()
                            if key.startswith("request:")
                            and value["owner"]["submissionId"] == "second"]
                [nested] = [value for value in frozen["messages"]
                            if value["role"] == "assistant"]
                self.assertEqual(nested["responseRef"], reference)
                self.assertEqual(nested["turnId"], message["turnId"])
                frozen_versions = [change["value"] for row in self.rows(session)
                                   for change in row["changes"]
                                   if change["id"].startswith("request:")
                                   and change["value"]["owner"]["submissionId"] == "second"]
                for version in frozen_versions:
                    [physical] = [value for value in version["messages"]
                                  if value["role"] == "assistant"]
                    self.assertNotIn("content", physical)
                    self.assertNotIn("blocks", physical)
                    self.assertEqual(physical["responseRef"], reference)
                self.assertTrue(all(len(line) <= MAX_RECORD_BYTES for line in
                                    session._journal.path.read_bytes().splitlines(True)))
                canonical = [change for row in self.rows(session)
                             for change in row["changes"]
                             if "resultBody" in change["value"]]
                self.assertEqual(len(canonical), len(artifacts))
                saved = copy.deepcopy(session._journal.records)
                before = session._journal.path.read_bytes()
                await self.servers[-1].close()
                cold_protocol = ScriptProtocol([])
                cold = self.create(cold_protocol, channel=session.channel,
                                   directory=session._journal.path.parent.parent,
                                   session_id=session.session_id)
                self.assertEqual(cold._journal.records, saved)
                self.assertEqual(cold.response(reference)["blocks"], event["blocks"])
                self.assertEqual(cold.find_input("first")["output"], text)
                self.assertIn(message, cold.messages()["messages"])
                replay = await cold.submit(request_id="first", content=None)
                self.assertEqual(await replay.wait(), await submitted.wait())
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(cold._journal.path.read_bytes(), before)

    async def test_actual_compaction_completion_uses_replacement(self):
        event = response("done")
        protocol = compact.ScriptedProtocol([compact.REPLY, compact.SUMMARY, event])
        session = self.create(protocol, provider=compact.PROVIDER)
        await (await session.submit(request_id="first", content="q")).wait()
        self.assertEqual(await (await session.submit(
            request_id="second", content=compact.QUESTION)).wait(),
            {"status": "completed", "output": "done"})
        reference, _ = self.assert_completion(session, "second", event)
        [span] = [value for key, value in session._journal.records.items()
                  if key.startswith("compaction:")]
        self.assertEqual(reference, span["replacement"])
        self.assertNotIn(reference, (span["source"], span["summary"]))
        self.assertEqual(len(protocol.requests), 3)
        self.assertEqual(session.response(reference)["blocks"], event["blocks"])

    async def test_steer_and_child_join_defer_old_candidate_without_referencing_it(self):
        for boundary in ("ready", "clock", "child-join"):
            with self.subTest(boundary=boundary):
                gate, child_gate = asyncio.Event(), asyncio.Event()
                obsolete, final = response("obsolete"), response("revised")
                parent = Lane(([create_call("probe")] if boundary == "child-join" else [])
                              + [(gate, obsolete), final])
                child = Lane([(child_gate, tool_result(("end", '{"answer":"child"}')))])
                protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
                channel = define_interactive_channel(
                    name="chat", version="1", model="prov/text", instructions=PARENT_MARKER,
                    delegation=DELEGATION if boundary == "child-join" else None)
                session = self.create(protocol, channel=channel)
                owner = await session.submit(request_id="owner", content="question")
                await test_delivery.DeliveryTests._eventually(
                    lambda: parent.streams == (2 if boundary == "child-join" else 1))
                injected = []

                def admit():
                    injected.append(inline(session.submit(
                        request_id="steer", content="focus", mode="steer")))

                ready = wait_graph.ready_to_finish
                clock = ReentrantClock()
                time_util.use_clock(clock)

                async def arm(*args, **kwargs):
                    result = await ready(*args, **kwargs)
                    if not injected:
                        clock.callback = admit
                    return result

                with mock.patch.object(wait_graph, "ready_to_finish",
                                       side_effect=arm if boundary == "clock" else ready):
                    if boundary == "ready":
                        admit()
                    gate.set()
                    if boundary == "child-join":
                        await test_delivery.DeliveryTests._eventually(lambda: session._waiters)
                        admit()
                        await test_delivery.DeliveryTests._eventually(lambda: parent.streams == 3)
                        self.assertFalse(owner._done.is_set())
                        child_gate.set()
                    expected = {"status": "completed", "output": "revised"}
                    self.assertEqual(await asyncio.wait_for(owner.wait(), 2), expected)
                self.assertEqual(len(injected), 1)
                self.assertEqual(await injected[0].wait(), expected)
                reference, _ = self.assert_completion(session, "owner", final)
                self.assertEqual(session.find_input("steer")["output"], "revised")
                self.assertEqual(session._inputs["steer"]["turnId"],
                                 session._inputs["owner"]["turnId"])
                self.assertEqual(session._turns[session._inputs["owner"]["turnId"]]["requestId"],
                                 "owner")
                [old_ref] = [key[len("request:"):] for key, value in
                             session._journal.records.items() if key.startswith("request:")
                             and value.get("result", {}).get("text") == "obsolete"]
                self.assertNotEqual(reference, old_ref)
                self.assertFalse(any(value.get("responseRef") == old_ref
                                     for key, value in session._journal.records.items()
                                     if key.startswith(("message:", "turn:"))))
                self.assertNotIn("obsolete", [value["content"] for value in session._messages])
                await self.servers[-1].close()

    async def test_final_terminal_clock_stop_close_and_deadline_never_consume_ref(self):
        for action in ("stop", "close", "deadline"):
            with self.subTest(action=action):
                clock = ReentrantClock()
                time_util.use_clock(clock)
                protocol = ScriptProtocol([response("original")])
                channel = define_interactive_channel(
                    name="chat", version="1", model="prov/text", instructions=PARENT_MARKER,
                    limits={"timeoutMs": 60000})
                session = self.create(protocol, channel=channel)
                ready = wait_graph.ready_to_finish
                fired = []

                def intervene():
                    fired.append(action)
                    if action == "stop":
                        stop = {"status": "cancelled", "requestId": "owner",
                                "requestedAt": clock.now().isoformat()}
                        session._append([{"id": "stop", "value": stop}])
                        session._stop = stop
                    elif action == "close":
                        session._closing = True
                    else:
                        clock.advance(60000)

                async def arm(*args, **kwargs):
                    result = await ready(*args, **kwargs)
                    clock.callback = intervene
                    return result

                with mock.patch.object(wait_graph, "ready_to_finish", side_effect=arm):
                    submitted = await session.submit(request_id="owner", content="go")
                    self.assertTrue(await submitted._join(2))
                self.assertEqual(fired, [action])
                self.assertEqual(protocol.calls, 1)
                [request] = [value for key, value in session._journal.records.items()
                             if key.startswith("request:")]
                self.assertEqual(request["result"]["text"], "original")
                self.assert_no_terminal_refs(session)
                turn = session._turns[session._inputs["owner"]["turnId"]]
                self.assertEqual(turn["status"], {"stop": "cancelled", "close": "running",
                                                 "deadline": "failed"}[action])
                self.assertFalse(any(change["id"].startswith("turn:")
                                     and change["value"]["status"] == "completed"
                                     for row in self.rows(session) for change in row["changes"]))
                await self.servers[-1].close()

    async def test_length_keeps_adopted_result_without_normal_message_or_terminal_ref(self):
        event = response("partial", stop="length")
        protocol = ScriptProtocol([event])
        session = self.create(protocol)
        self.assertEqual(await (await session.submit(request_id="owner", content="go")).wait(),
                         {"status": "failed", "code": "truncated-output"})
        self.assert_no_terminal_refs(session)
        self.assertEqual([value["role"] for value in session._messages], ["system", "user"])
        [request] = [value for key, value in session._journal.records.items()
                     if key.startswith("request:")]
        self.assertEqual(request["result"], {field: event[field]
                                           for field in ("text", "blocks", "stop")})
        self.assertEqual(protocol.calls, 1)

    async def test_unadopted_plain_preserves_legacy_shape_without_guessing_a_ref(self):
        protocol = ScriptProtocol([response("same"), response("same")])
        session = self.create(protocol)
        await (await session.submit(request_id="first", content="go")).wait()
        record_attempt = session._record_attempt

        def reject(request_id, reference, attempt):
            if request_id == "second" and attempt["status"] == "succeeded":
                return False
            return record_attempt(request_id, reference, attempt)

        with mock.patch.object(session, "_record_attempt", side_effect=reject):
            self.assertEqual(await (await session.submit(
                request_id="second", content="again")).wait(),
                {"status": "completed", "output": "same"})
        message = session._messages[-1]
        self.assertEqual(message, {"role": "assistant", "content": "same",
                                   "turnId": session._inputs["second"]["turnId"], "index": 4})
        self.assertNotIn("responseRef", session._turns[message["turnId"]])
        [request] = [value for key, value in session._journal.records.items()
                     if key.startswith("request:")
                     and value["owner"]["submissionId"] == "second"]
        self.assertNotIn("result", request)
        self.assertEqual(protocol.calls, 2)

    async def test_equal_structured_end_generation_and_host_finish_do_not_gain_terminal_ref(self):
        for kind in ("end", "generation", "host-finish"):
            with self.subTest(kind=kind):
                text = '{"answer":"same"}'
                event = response(text)
                tools = []
                if kind == "end":
                    tool = define_tool(name="work", description="Work.",
                                       parameters={"type": "object"}, execute=lambda _: {})
                    tools = [tool]

                    async def advance(_state, ctx):
                        ctx.finish(await ctx.investigate("scan", "probe", "go"))

                    channel = define_workflow_channel(
                        name="chat", version="1", initial=lambda _: {}, advance=advance,
                        execute={"configurations": {"probe": {
                            "model": "prov/text", "instructions": "Probe.",
                            "tools": [tool.name], "end": END_SCHEMA}}})
                    event.update(stop="tools", toolCalls=tool_result(("end", text))["toolCalls"])
                    expected = {"answer": "same"}
                elif kind == "generation":
                    channel = define_generation_channel(
                        name="chat", version="1", model="prov/text", instructions="Generate.",
                        read_output=lambda value, _: value)
                    expected = text
                else:
                    async def advance(_state, ctx):
                        sampled = await ctx.request("sample", "probe", "go")
                        self.assertEqual(sampled, text)
                        ctx.finish(text)
                    channel = define_workflow_channel(
                        name="chat", version="1", initial=lambda _: {}, advance=advance,
                        execute={"configurations": {"probe": {
                            "model": "prov/text", "instructions": "Probe."}}})
                    expected = text
                protocol = ScriptProtocol([event])
                session = self.create(protocol, channel=channel, tools=tools)
                self.assertEqual(await (await session.submit(request_id="owner", content="go")).wait(),
                                 {"status": "completed", "output": expected})
                self.assert_no_terminal_refs(session)
                self.assertEqual(protocol.calls, 1)
