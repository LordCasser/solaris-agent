"""Current authorization when a completed investigation is delivered."""

import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (create_agent_server, define_tool,
                           define_workflow_channel)

from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import END_SCHEMA, FETCH_SCHEMA, ScriptProtocol, tool_result


class InvestigationCacheAccessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(
            prefix="solaris-investigation-cache-access-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def channel(self, advance):
        return define_workflow_channel(
            name="flow", version="1",
            initial=lambda content: {"original": content}, advance=advance,
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Investigate.",
                          "tools": ["fetch"], "end": END_SCHEMA}}})

    def create(self, channel, protocol, authorize, tool):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            protocol=protocol, authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            registered_tools=[tool])
        return self.server.create_session(
            channel=channel.name, session_id=str(uuid4()), principal=PRINCIPAL)

    def fork(self, session):
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        return session.rewind(
            operation_id="fork", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))["branch"]

    async def test_cached_candidate_delivery_rechecks_original_resource_access(self):
        for decision_value, expected in (
                (False, {"status": "failed", "code": "forbidden"}),
                (None, {"status": "blocked",
                       "code": "authorization-unavailable"})):
            with self.subTest(decision=decision_value):
                if self.server is not None:
                    await self.server.close()
                    self.server = None

                decision = {"resource": True}
                resource_reads = []
                candidates = {"produced": [], "reused": [], "delivered": []}

                def authorize(access):
                    if (access["action"] == "read"
                            and access.get("tool", {}).get("name") == "fetch"):
                        resource_reads.append(access)
                        return decision["resource"]
                    return True

                async def advance(state, ctx):
                    if not state["saved"]:
                        candidate = await ctx.investigate(
                            "cached", "probe", "source material")
                        candidates["produced"].append(candidate)
                        ctx.save(candidate)
                    elif ctx._record["requestId"] == "A":
                        candidate = await ctx.investigate(
                            "cached", "probe", "unused material")
                        candidates["reused"].append(candidate)
                        ctx.finish(candidate)
                    else:
                        decision["resource"] = decision_value
                        resource_reads.clear()
                        candidate = await ctx.investigate(
                            "cached", "probe", "unused material")
                        candidates["delivered"].append(candidate)
                        ctx.finish(candidate)

                tool = define_tool(
                    name="fetch", description="Fetch source material.",
                    parameters=FETCH_SCHEMA,
                    parse=lambda value: {**value, "padding": "p" * 70000},
                    sources=["research"],
                    execute=lambda value: {"answer": value["q"]})
                protocol = ScriptProtocol([
                    tool_result(("fetch", '{"q":"source"}')),
                    tool_result(("end", '{"answer":"from source"}'))])
                session = self.create(
                    self.channel(advance), protocol, authorize, tool)

                original = await session.submit(request_id="A", content="input")
                self.assertEqual(
                    await original.wait(),
                    {"status": "completed", "output": {"answer": "from source"}})
                self.assertEqual(len(candidates["produced"]), 1)
                self.assertEqual(candidates["reused"], candidates["produced"])
                self.assertEqual(protocol.calls, 2)

                investigation = session._workflow["investigations"]["cached"]
                conversation = session._journal.records[
                    investigation["conversationKey"]]
                producer = next(
                    value for key, value in session._journal.records.items()
                    if (key.startswith("call:")
                            and value.get("turnId") == conversation["turnId"]
                            and value.get("name") == "fetch"))
                prepared = producer["prepared"]
                self.assertEqual(set(prepared), {"preparedRef", "bytes"})
                self.assertGreater(prepared["bytes"], 64 * 1024)

                branch = self.fork(session)
                continued = await session.continue_workflow(
                    request_id="B", branch_id=branch["branchId"])
                result = await continued.wait()
                self.assertEqual(result, expected)
                self.assertEqual(candidates["delivered"], [])
                self.assertEqual(protocol.calls, 2)
                self.assertEqual(len(resource_reads), 1)
                access = resource_reads[0]
                self.assertEqual(access["action"], "read")
                self.assertEqual(access["tool"], {
                    "name": "fetch",
                    "arguments": {"q": "source", "padding": "p" * 70000}})
                self.assertEqual(access["sources"], ["research"])
