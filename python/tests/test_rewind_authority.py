"""Rewind target authority through real Session APIs (three bounded cases)."""

import asyncio
import copy
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.session import history

from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import END_SCHEMA, ScriptProtocol, text_result, tool_result


class RewindAuthorityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-rewind-authority-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def create(self, protocol, *, channel=None, tools=(), authorize=None):
        channel = channel or define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            registered_tools=tools, protocol=protocol,
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server.create_session(
            channel=channel.name, session_id=str(uuid4()), principal=PRINCIPAL)

    def path(self, session):
        return self.data_dir / session.channel.name / (session.session_id + ".jsonl")

    def unchanged(self, session, protocol):
        return (session._journal.seq, self.path(session).read_bytes(),
                copy.deepcopy(session._journal.records["current"]),
                tuple(session._inputs), tuple(session._submissions),
                tuple(key for key in session._journal.records
                      if key.startswith("node:")), protocol.calls)

    def rejected(self, session, protocol, code, **arguments):
        before = self.unchanged(session, protocol)
        with self.assertRaises(ServiceError) as raised:
            session.rewind(**arguments)
        self.assertEqual(raised.exception.code, code)
        self.assertEqual(self.unchanged(session, protocol), before)

    async def finish(self, session, request_id):
        submission = await session.submit(request_id=request_id, content=request_id)
        result = await asyncio.wait_for(submission.wait(), 5)
        self.assertEqual(result["status"], "completed", result)
        return session.safe_points()["items"][-1]

    async def test_interactive_target_uses_original_prepared_sources_and_replay_gate(self):
        decisions, reads = {}, []
        action_decisions = {}

        def authorize(access):
            if access["action"] == "read" and "tool" in access:
                reads.append(copy.deepcopy(access))
                return decisions.get(access["tool"]["arguments"]["resource"], True)
            return action_decisions.get(access["action"], True)

        producer = define_tool(
            name="producer", description="Read prefix.",
            parameters={"type": "object"}, sources=["prefix-source"],
            parse=lambda raw: {"resource": raw["raw"].upper(),
                               "padding": "p" * 70000},
            execute=lambda context: {"resource": context["arguments"]["resource"]})
        sibling = define_tool(
            name="sibling", description="Read suffix.",
            parameters={"type": "object"}, sources=["suffix-source"],
            execute=lambda context: context["arguments"])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["producer", "sibling"])
        protocol = ScriptProtocol([
            text_result("a1"), text_result("a2"),
            tool_result(("producer", '{"raw":"a3"}')), text_result("a3"),
            tool_result(("sibling", '{"resource":"A4"}')), text_result("a4"),
            text_result("b4")])
        session = self.create(protocol, channel=channel,
                              tools=[producer, sibling], authorize=authorize)
        for request_id in ("A1", "A2", "A3"):
            point = await self.finish(session, request_id)
        old_call = copy.deepcopy(next(
            value for key, value in session._journal.records.items()
            if key.startswith("call:") and value["name"] == "producer"))
        self.assertEqual(set(old_call["prepared"]), {"preparedRef", "bytes"})
        self.assertGreater(old_call["prepared"]["bytes"], 70000)
        suffix_point = await self.finish(session, "A4")
        expected = dict(session._journal.records["current"])
        arguments = {"operation_id": "fork", "point_id": point["pointId"],
                     "expected_head": expected}
        decisions["A4"] = False
        reads.clear()
        before = self.unchanged(session, protocol)
        receipt = session.rewind(**arguments)
        self.assertTrue(reads, "rewind must authorize the target History closure")
        self.assertTrue(all(access["tool"] == {
            "name": "producer", "arguments": {"resource": "A3", "padding": "p" * 70000}}
            and access["sources"] == ["prefix-source"] for access in reads))
        self.assertEqual(receipt["branch"]["head"], point["nodeId"])
        self.assertEqual(session._journal.seq, before[0] + 1)
        appended = json.loads(self.path(session).read_bytes()[len(before[1]):])
        self.assertEqual({item["id"].split(":")[0] for item in appended["changes"]},
                         {"branch", "current", "rewind"})
        self.assertEqual(len(appended["changes"]), 4)
        self.assertEqual(self.unchanged(session, protocol)[3:], before[3:])
        self.assertEqual(session._journal.records["call:" + old_call["callRef"]], old_call)

        for decision, code in ((False, "forbidden"),
                               (None, "authorization-unavailable")):
            decisions["A3"] = decision
            self.rejected(session, protocol, code, **arguments)
            self.rejected(session, protocol, code, operation_id="new-" + code,
                          point_id=point["pointId"],
                          expected_head=dict(session._journal.records["current"]))
        decisions["A3"] = True
        for action in ("read", "rewind"):
            for decision, code in ((False, "forbidden"),
                                   (None, "authorization-unavailable")):
                action_decisions[action] = decision
                self.rejected(session, protocol, code, **arguments)
            action_decisions[action] = True
        await self.finish(session, "B4")
        # A4 is on frozen A, outside current B's chain; locate its actual path.
        frozen_arguments = {"operation_id": "frozen-a4",
                            "point_id": suffix_point["pointId"],
                            "expected_head": dict(session._journal.records["current"])}
        self.rejected(session, protocol, "forbidden", **frozen_arguments)
        decisions["A4"] = True
        reads.clear()
        frozen_receipt = session.rewind(**frozen_arguments)
        self.assertEqual(frozen_receipt["branch"]["head"], suffix_point["nodeId"])
        self.assertEqual({access["tool"]["name"] for access in reads},
                         {"producer", "sibling"})
        self.assertTrue(any(access["sources"] == ["suffix-source"] for access in reads))
        decisions["A4"] = False
        reads.clear()
        before = self.unchanged(session, protocol)
        self.assertEqual(session.rewind(**arguments), {**receipt, "created": False})
        self.assertEqual(self.unchanged(session, protocol), before)
        self.assertTrue(reads)
        self.assertTrue(all(access["tool"]["name"] == "producer" for access in reads))

    async def test_workflow_uses_saved_investigation_identity_and_empty_start_read(self):
        decisions, reads, parsed = {}, [], []
        session_read = [True]

        def authorize(access):
            if access["action"] == "read":
                reads.append(copy.deepcopy(access))
                if "tool" in access:
                    resource = access["tool"]["arguments"].get("resource")
                    return decisions.get(resource, True)
                return session_read[0]
            return True

        def initial(content):
            parsed.append(content)
            return {"original": content}

        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save(await ctx.investigate("adopted", "probe", "A3"))
            else:
                ctx.finish(await ctx.investigate("late", "probe", "A4"))

        tool = define_tool(
            name="fetch", description="Read workflow source.",
            parameters={"type": "object"}, sources=["workflow-source"],
            parse=lambda raw: {"resource": raw["raw"].upper(),
                               "padding": "p" * 70000},
            execute=lambda context: {"resource": context["arguments"]["resource"]})
        channel = define_workflow_channel(
            name="flow", version="1", initial=initial, advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Investigate.",
                "tools": ["fetch"], "end": END_SCHEMA}}})
        protocol = ScriptProtocol([
            tool_result(("fetch", '{"raw":"a3"}')),
            tool_result(("end", '{"answer":"A3"}')),
            tool_result(("fetch", '{"raw":"a4"}')),
            tool_result(("end", '{"answer":"A4"}'))])
        session = self.create(protocol, channel=channel, tools=[tool], authorize=authorize)
        # Before initial there is no workflow-start point to invent or read.
        self.assertEqual(session.safe_points()["items"], [])
        missing = dict(session._journal.records["current"])
        self.rejected(session, protocol, "rewind-point-not-found",
                      operation_id="before-initial", point_id="missing",
                      expected_head=missing)
        original = await session.submit(request_id="A", content="original text")
        self.assertEqual(await asyncio.wait_for(original.wait(), 5),
                         {"status": "completed", "output": {"answer": "A4"}})
        points = session.safe_points()["items"]
        point = next(item for item in points if item["kind"] == "workflow-checkpoint")
        start = next(item for item in points if item["kind"] == "workflow-start")
        expected = dict(session._journal.records["current"])
        target = history.snapshot(session, expected["branchId"], point["nodeId"])
        adopted = copy.deepcopy(target.records["workflow"])
        self.assertEqual(adopted["investigations"], {"adopted": {
            "conversationKey": "conversation:investigation:adopted",
            "status": "completed", "candidate": {"answer": "A3"}}})
        self.assertNotIn("late", adopted["investigations"])
        source_keys = [key for key in session._journal.records
                       if key.startswith(("call:", "request:", "conversation:", "input:"))]
        sources = {key: copy.deepcopy(session._journal.records[key]) for key in source_keys}
        latest = copy.deepcopy(session._journal.records["workflow"])
        arguments = {"operation_id": "workflow-fork", "point_id": point["pointId"],
                     "expected_head": expected}
        decisions["A4"] = False
        reads.clear()
        before = self.unchanged(session, protocol)
        receipt = session.rewind(**arguments)
        producers = [access for access in reads
                     if access.get("tool", {}).get("name") == "fetch"]
        self.assertTrue(producers)
        self.assertTrue(all(access["tool"]["arguments"] == {
            "resource": "A3", "padding": "p" * 70000}
            and access["sources"] == ["workflow-source"] for access in producers))
        self.assertEqual(receipt["branch"]["head"], point["nodeId"])
        self.assertEqual(self.unchanged(session, protocol)[3:], before[3:])
        self.assertEqual(session._journal.records["workflow"], latest)
        for key, value in sources.items():
            self.assertEqual(session._journal.records[key], value)
        for decision, code in ((False, "forbidden"),
                               (None, "authorization-unavailable")):
            decisions["A3"] = decision
            self.rejected(session, protocol, code, **arguments)
            self.rejected(session, protocol, code, operation_id="workflow-" + code,
                          point_id=point["pointId"],
                          expected_head=dict(session._journal.records["current"]))
        decisions["A3"] = True
        before = self.unchanged(session, protocol)
        self.assertEqual(session.rewind(**arguments), {**receipt, "created": False})
        self.assertEqual(self.unchanged(session, protocol), before)

        # The fixed initial checkpoint has no investigation, but still needs read.
        start_arguments = {"operation_id": "workflow-start", "point_id": start["pointId"],
                           "expected_head": dict(session._journal.records["current"])}
        for decision, code in ((False, "forbidden"),
                               (None, "authorization-unavailable")):
            session_read[0] = decision
            self.rejected(session, protocol, code, **start_arguments)
        session_read[0] = True
        decisions["A3"] = False
        reads.clear()
        before = self.unchanged(session, protocol)
        start_receipt = session.rewind(**start_arguments)
        self.assertEqual(start_receipt["branch"]["head"], start["nodeId"])
        self.assertEqual(len(reads), 1)
        self.assertNotIn("tool", reads[0])
        self.assertEqual(self.unchanged(session, protocol)[3:], before[3:])
        for decision, code in ((False, "forbidden"),
                               (None, "authorization-unavailable")):
            session_read[0] = decision
            self.rejected(session, protocol, code, **start_arguments)
        self.assertEqual(parsed, ["original text"])
        self.assertEqual(protocol.calls, 4)

    async def test_reentrant_read_rechecks_branch_head_and_operation_receipt(self):
        on_read = [None]

        def authorize(access):
            if access["action"] == "read" and on_read[0] is not None:
                callback, on_read[0] = on_read[0], None
                callback()
            return True

        protocol = ScriptProtocol([text_result("a1"), text_result("a2"),
                                   text_result("new branch input")])
        session = self.create(protocol, authorize=authorize)
        point = await self.finish(session, "A1")
        later = await self.finish(session, "A2")
        observed, winning = [], []
        expected = dict(session._journal.records["current"])
        before = self.unchanged(session, protocol)

        def switch_during_read():
            observed.append(session.view())
            winning.append(session.rewind(
                operation_id="inner", point_id=point["pointId"],
                expected_head=expected))
            observed.append(self.unchanged(session, protocol))

        on_read[0] = switch_during_read
        with self.assertRaises(ServiceError) as raised:
            session.rewind(operation_id="outer", point_id=point["pointId"],
                           expected_head=expected)
        self.assertEqual(raised.exception.code, "stale-branch")
        self.assertEqual(self.unchanged(session, protocol), observed[-1])
        self.assertEqual(session._journal.records["current"], winning[-1]["branch"])
        self.assertNotIn("rewind:outer", session._journal.records)
        self.assertEqual(session._journal.seq, before[0] + 1)
        self.assertEqual(self.unchanged(session, protocol)[3:], before[3:])
        appended = json.loads(self.path(session).read_bytes()[len(before[1]):])
        self.assertEqual(len(appended["changes"]), 4)

        # Nested rewind keeps the logical head but changes branch identity.
        expected = dict(session._journal.records["current"])
        arguments = {"operation_id": "same", "point_id": point["pointId"],
                     "expected_head": expected}

        def claim_same_operation():
            winning.append(session.rewind(**arguments))
            observed.append(self.unchanged(session, protocol))

        on_read[0] = claim_same_operation
        replay = session.rewind(**arguments)
        self.assertEqual(replay, {**winning[-1], "created": False})
        self.assertEqual(self.unchanged(session, protocol), observed[-1])
        self.assertNotEqual(winning[-1]["branch"]["branchId"], expected["branchId"])
        self.assertEqual(winning[-1]["branch"]["head"], expected["head"])

        expected = dict(session._journal.records["current"])

        def claim_different_point():
            winning.append(session.rewind(
                operation_id="conflict", point_id=later["pointId"],
                expected_head=expected))
            observed.append(self.unchanged(session, protocol))

        on_read[0] = claim_different_point
        with self.assertRaises(ServiceError) as raised:
            session.rewind(operation_id="conflict", point_id=point["pointId"],
                           expected_head=expected)
        self.assertEqual(raised.exception.code, "rewind-id-conflict")
        self.assertEqual(self.unchanged(session, protocol), observed[-1])
        self.assertEqual(session._journal.records["current"], winning[-1]["branch"])

        expected = dict(session._journal.records["current"])
        admitted = []

        def submit_during_read():
            pending = session.submit(request_id="new-input", content="new-input")
            try:
                pending.send(None)
            except StopIteration as completed:
                admitted.append(completed.value)
            else:
                self.fail("submit must reach its real synchronous admission boundary")
            observed.append(self.unchanged(session, protocol))

        on_read[0] = submit_during_read
        with self.assertRaises(ServiceError) as raised:
            session.rewind(operation_id="after-input", point_id=point["pointId"],
                           expected_head=expected)
        self.assertEqual(raised.exception.code, "stale-branch")
        self.assertEqual(self.unchanged(session, protocol), observed[-1])
        current = session._journal.records["current"]
        self.assertEqual(current["branchId"], expected["branchId"])
        self.assertNotEqual(current["head"], expected["head"])
        self.assertNotIn("rewind:after-input", session._journal.records)
        self.assertEqual(session._journal.records["input:new-input"]["branchId"],
                         expected["branchId"])
        self.assertEqual((await asyncio.wait_for(admitted[0].wait(), 5))["status"],
                         "completed")
        self.assertEqual(protocol.calls, 3)
