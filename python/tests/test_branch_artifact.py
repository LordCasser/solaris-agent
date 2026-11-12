"""S3 artifact reads through real conversations and their selected branch."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.tool import evidence

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, observe_child)
from .test_tools import ScriptProtocol, text_result, tool_result


SECRET = "branch-sibling-secret-" * 500
PREFIX = "inherited-private-material-" * 400
SCHEMA = {"type": "object", "properties": {"resource": {"type": "string"}},
          "required": ["resource"]}


def artifact_ref(value):
    return hashlib.sha256(evidence.serialize(value)).hexdigest()


def read_call(reference, *, offset=0, limit=8):
    return ("read_artifact", json.dumps({"artifactRef": reference,
                                         "offset": offset, "limit": limit}))


class BranchArtifactTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-s3-artifact-")
        self.data_dir = Path(self.temp.name)
        self.servers = []

    async def asyncTearDown(self):
        for server in self.servers:
            await server.close()
        self.temp.cleanup()

    def create(self, protocol, channel, tools, authorize):
        server = create_agent_server(
            data_dir=self.data_dir / str(len(self.servers)),
            channels=[channel], providers=[PROVIDER],
            registered_tools=tools, protocol=protocol, authorize=authorize,
            resolve_credential=lambda _principal, _ref: "credential")
        self.servers.append(server)
        return server.create_session(channel=channel.name, session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    def channel(self, tools=("fetch",), *, delegation=None, instructions="Chat."):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=instructions,
            tools=list(tools) if tools else None, delegation=delegation)

    def fetch(self, sources, value):
        return define_tool(name="fetch", description="Get material.",
                           parameters=SCHEMA, sources=sources,
                           execute=lambda _context: value)

    @staticmethod
    def read_record(session):
        return next(call for call in reversed(list(session._calls.values()))
                    if call["name"] == "read_artifact")

    @staticmethod
    def receipt(session, call):
        return next(message for message in session._messages
                    if message.get("role") == "tool"
                    and message["callRef"] == call["callRef"])

    async def submit(self, session, request_id):
        return await (await session.submit(request_id=request_id,
                                           content=request_id)).wait()

    async def test_sibling_ref_is_unaddressable_without_auth_or_evidence_io(self):
        accesses = []
        holder = []
        ref = artifact_ref({"secret": SECRET})
        protocol = ScriptProtocol([
            text_result("a1"), text_result("a2"), text_result("a3"),
            tool_result(("fetch", '{"resource":"A4"}')), text_result("a4"),
            tool_result(read_call(ref)), text_result("b4"), text_result("b5")])

        def authorize(access):
            if (holder and access["action"] == "read" and "tool" in access
                    and any(call["name"] == "read_artifact"
                            and call["status"] == "running"
                            for call in holder[0]._calls.values())):
                accesses.append(access)
            return True

        session = self.create(protocol, self.channel(),
                              [self.fetch(["sibling-source"], {"secret": SECRET})],
                              authorize)
        holder.append(session)
        for request in ("A1", "A2", "A3"):
            self.assertEqual((await self.submit(session, request))["status"],
                             "completed")
            point = session.safe_points()["items"][-1]
        self.assertEqual((await self.submit(session, "A4"))["status"], "completed")
        a4_index = session._messages[-1]["index"]
        frozen = session.messages()
        physical_count = len(session._messages)
        session.rewind(operation_id="fork", point_id=point["pointId"],
                       expected_head={"branchId": frozen["branchId"],
                                      "head": frozen["head"]})
        accesses.clear()
        with patch.object(evidence, "read", wraps=evidence.read) as read_bytes:
            self.assertEqual(await self.submit(session, "B4"),
                             {"status": "completed", "output": "b4"})
            self.assertEqual(read_bytes.call_count, 0)
        call = self.read_record(session)
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("failed", "artifact-not-found"))
        self.assertNotIn("evidence", call)
        self.assertEqual((self.receipt(session, call)["isError"],
                          self.receipt(session, call)["content"]),
                         (True, "Tool error: artifact-not-found."))
        self.assertEqual(accesses, [])
        self.assertGreater(len(session._messages), physical_count)
        self.assertGreater(session._messages[-2]["index"], a4_index)
        self.assertEqual((await self.submit(session, "B5"))["status"], "completed")
        self.assertNotIn(SECRET, json.dumps(session._history()))
        self.assertNotIn(SECRET, json.dumps(session.messages()))
        self.assertNotIn(SECRET, json.dumps(protocol.requests[-1]["payload"]))
        self.assertIn(ref, [record["evidence"]["artifactRef"]
                            for record in session._calls.values()
                            if record["name"] == "fetch"])

    async def test_prefix_grants_check_original_reader_and_only_producer_sources(self):
        ref = artifact_ref({"blob": PREFIX})
        for decision in ("allow", "reader-deny", "producer-deny",
                         "reader-unknown", "producer-unknown"):
            with self.subTest(decision=decision):
                accesses = []
                session_holder = []

                def authorize(access):
                    session = session_holder[0] if session_holder else None
                    running = session is not None and any(
                        call["name"] == "read_artifact"
                        and call["status"] == "running"
                        for call in session._calls.values())
                    if running and access["action"] == "read" and "tool" in access:
                        accesses.append(access)
                        name = access["tool"]["name"]
                        if (name == "read_artifact" and decision == "reader-deny"
                                or name == "fetch" and decision == "producer-deny"):
                            return False
                        if (name == "read_artifact" and decision == "reader-unknown"
                                or name == "fetch" and decision == "producer-unknown"):
                            return None
                    return True

                other = define_tool(
                    name="other", description="Unrelated source.",
                    parameters=SCHEMA, sources=["unrelated-source"],
                    execute=lambda _context: {"blob": PREFIX})
                protocol = ScriptProtocol([
                    tool_result(("fetch", '{"resource":"PREFIX"}'),
                                ("other", '{"resource":"other"}')),
                    text_result("a1"), text_result("a2"), text_result("a3"),
                    text_result("a4"), tool_result(read_call(ref)),
                    text_result("b4")])
                session = self.create(protocol, self.channel(("fetch", "other")),
                                      [self.fetch(["prefix-source"],
                                                  {"blob": PREFIX}), other], authorize)
                session_holder.append(session)
                for request in ("A1", "A2", "A3"):
                    self.assertEqual((await self.submit(session, request))["status"],
                                     "completed")
                    point = session.safe_points()["items"][-1]
                self.assertEqual((await self.submit(session, "A4"))["status"],
                                 "completed")
                frozen = session.messages()
                session.rewind(operation_id="fork", point_id=point["pointId"],
                               expected_head={"branchId": frozen["branchId"],
                                              "head": frozen["head"]})
                with patch.object(evidence, "read", wraps=evidence.read) as read_bytes:
                    result = await self.submit(session, "B4")
                    self.assertEqual(read_bytes.call_count, 1 if decision == "allow" else 0)
                call = self.read_record(session)
                self.assertEqual([access["tool"]["name"] for access in accesses],
                                 ["read_artifact"] if decision.startswith("reader-")
                                 else ["read_artifact", "fetch"])
                self.assertTrue(all(access["sources"] == ["prefix-source"]
                                    for access in accesses))
                self.assertEqual(accesses[0]["tool"]["arguments"],
                                 json.loads(read_call(ref)[1]))
                if len(accesses) == 2:
                    self.assertEqual(accesses[1]["tool"]["arguments"],
                                     {"resource": "PREFIX"})
                if decision == "allow":
                    self.assertEqual(result, {"status": "completed", "output": "b4"})
                    self.assertEqual(call["status"], "succeeded")
                    self.assertEqual(call["evidence"]["value"]["text"],
                                     '{"blob":')
                else:
                    code = ("authorization-unavailable" if "unknown" in decision
                            else "forbidden")
                    self.assertEqual(result["status"],
                                     "blocked" if "unknown" in decision else "completed")
                    self.assertEqual((call["status"], call["error"]["code"]),
                                     ("not-executed", code))
                    self.assertNotIn("evidence", call)
                    self.assertEqual(self.receipt(session, call)["isError"], True)

    async def test_same_batch_prepared_ref_and_configured_carriers(self):
        blob = {"blob": PREFIX}
        ref = artifact_ref(blob)
        accesses = []
        holder = []
        protocol = ScriptProtocol([
            tool_result(("fetch", '{"resource":"same-batch"}'), read_call(ref)),
            text_result("done")])

        def authorize(access):
            if (holder and access["action"] == "read" and "tool" in access
                    and any(call["name"] == "read_artifact"
                            and call["status"] == "running"
                            for call in holder[0]._calls.values())):
                accesses.append(access)
            return True

        session = self.create(protocol, self.channel(),
                              [self.fetch(["main-source"], blob)], authorize)
        holder.append(session)
        self.assertEqual(await self.submit(session, "same"),
                         {"status": "completed", "output": "done"})
        self.assertEqual(self.read_record(session)["status"], "succeeded")
        self.assertEqual([(access["tool"]["name"], access["sources"])
                          for access in accesses],
                         [("read_artifact", ["main-source"]),
                          ("fetch", ["main-source"])])

        # The requested ref is the producer's prepared snapshot. A denied
        # reader must never materialize that snapshot during its own call.
        huge = {"resource": "x" * 66000}
        raw = json.dumps(huge)
        prepared_ref = artifact_ref(huge)
        reads_during_reader = []
        held = []

        def deny_reader(access):
            if (held and access["action"] == "read"
                    and access.get("tool", {}).get("name") == "read_artifact"
                    and any(call["name"] == "read_artifact"
                            and call["status"] == "running"
                            for call in held[0]._calls.values())):
                return False
            return True

        original_read = evidence.read

        def measured_read(*args):
            if held and any(call["name"] == "read_artifact"
                            and call["status"] == "running"
                            for call in held[0]._calls.values()):
                reads_during_reader.append(args)
            return original_read(*args)

        protocol = ScriptProtocol([
            tool_result(("fetch", raw), read_call(prepared_ref)),
            text_result("done")])
        session = self.create(protocol, self.channel(),
                              [self.fetch(["large-source"], {"ok": True})], deny_reader)
        held.append(session)
        with patch.object(evidence, "read", side_effect=measured_read):
            huge_result = await self.submit(session, "huge")
            self.assertEqual(huge_result["status"], "completed", huge_result)
        self.assertEqual(reads_during_reader, [])
        self.assertEqual(self.read_record(session)["error"]["code"], "forbidden")
        self.assertEqual(next(call["prepared"]["preparedRef"]
                              for call in session._calls.values()
                              if call["name"] == "fetch"), prepared_ref)

        for decision, expected in ((False, "completed"), (None, "blocked")):
            with self.subTest(producer_prepared_decision=decision):
                prepared_reads = []
                producer_accesses = []
                current = []

                def authorize_producer(access):
                    if (current and access["action"] == "read" and "tool" in access
                            and any(call["name"] == "read_artifact"
                                    and call["status"] == "running"
                                    for call in current[0]._calls.values())):
                        producer_accesses.append(access)
                        if access["tool"]["name"] == "fetch":
                            return decision
                    return True

                def observed_read(*args):
                    if (current and any(call["name"] == "read_artifact"
                                        and call["status"] == "running"
                                        for call in current[0]._calls.values())):
                        prepared_reads.append(args[1])
                    return original_read(*args)

                protocol = ScriptProtocol([
                    tool_result(("fetch", raw), read_call(prepared_ref)),
                    text_result("done")])
                session = self.create(
                    protocol, self.channel(),
                    [self.fetch(["large-source"], {"ok": True})], authorize_producer)
                current.append(session)
                with patch.object(evidence, "read", side_effect=observed_read):
                    result = await self.submit(session, "producer-revoked")
                self.assertEqual(result["status"], expected)
                self.assertEqual(prepared_reads, [prepared_ref])
                self.assertEqual([access["tool"]["name"]
                                  for access in producer_accesses],
                                 ["read_artifact", "fetch"])
                self.assertEqual(producer_accesses[-1]["tool"]["arguments"], huge)
                self.assertEqual(producer_accesses[-1]["sources"], ["large-source"])
                self.assertEqual(self.read_record(session)["error"]["code"],
                                 "forbidden" if decision is False
                                 else "authorization-unavailable")

        # Workflow investigation uses a configuration's declared sources;
        # the main channel has no fetch tool of its own.
        workflow_reads = []
        workflow_holder = []

        def workflow_authorize(access):
            if (workflow_holder and access["action"] == "read"
                    and access.get("tool", {}).get("name") == "read_artifact"
                    and any(call["name"] == "read_artifact"
                            and call["status"] == "running"
                            for call in workflow_holder[0]._calls.values())):
                workflow_reads.append(access)
            return True

        async def advance(_state, ctx):
            await ctx.investigate("task", "probe", "material")
            ctx.finish({"done": True})
        workflow = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe.",
                "tools": ["fetch"], "end": {"type": "object"}}}},
            initial=lambda _content: {}, advance=advance)
        protocol = ScriptProtocol([
            tool_result(("fetch", '{"resource":"workflow"}'), read_call(ref)),
            tool_result(("end", '{}'))])
        session = self.create(
            protocol, workflow, [self.fetch(["workflow-source"], blob)],
            workflow_authorize)
        workflow_holder.append(session)
        result = await (await session.submit(request_id="flow", content="{}")).wait()
        self.assertEqual(result, {"status": "completed", "output": {"done": True}})
        self.assertEqual(self.read_record(session)["status"], "succeeded")
        self.assertEqual([(access["tool"]["name"], access["sources"])
                          for access in workflow_reads if access["action"] == "read"
                          and access.get("tool", {}).get("name") == "read_artifact"],
                         [("read_artifact", ["workflow-source"])])

        # Child target tools have the same raw History ownership port; their
        # own conversation, not the parent's call table, owns the ref.
        child_reads = []
        child_holder = []

        def child_authorize(access):
            if (child_holder and access["action"] == "read"
                    and access.get("tool", {}).get("name") == "read_artifact"
                    and any(call["name"] == "read_artifact"
                            and call["status"] == "running"
                            for call in child_holder[0]._calls.values())):
                child_reads.append(access)
            return True

        delegation = {"maxGeneration": 1, "maxChildren": 2,
                      "targets": {"probe": {"model": "prov/text",
                                             "instructions": CHILD_MARKER,
                                             "tools": ["fetch"],
                                             "end": {"type": "object"}}}}
        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("child"), observe_child(),
                                 text_result("parent done")]),
            CHILD_MARKER: Lane([
                tool_result(("fetch", '{"resource":"child"}'), read_call(ref)),
                tool_result(("end", '{}'))])})
        session = self.create(
            protocol, self.channel(("fetch",), delegation=delegation,
                                   instructions=PARENT_MARKER),
            [self.fetch(["child-source"], blob)], child_authorize)
        child_holder.append(session)
        self.assertEqual(await self.submit(session, "child"),
                         {"status": "completed", "output": "parent done"})
        self.assertEqual(self.read_record(session)["status"], "succeeded")
        self.assertEqual([(access["tool"]["name"], access["sources"])
                          for access in child_reads if access["action"] == "read"
                          and access.get("tool", {}).get("name") == "read_artifact"],
                         [("read_artifact", ["child-source"])])
