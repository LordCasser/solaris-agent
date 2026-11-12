"""S3: real business commits carry nodes and qualified safe boundaries."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.records import timeline

from .fakes import PROVIDER, PRINCIPAL, FakeProtocol, PendingProtocol
from .test_workflow import ScriptProtocol, text_result, tool_result


class TimelineBusinessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-timeline-business-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def create(self, protocol=None, channel=None, tools=None, session_id=None):
        channel = channel or define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol or FakeProtocol(), registered_tools=tools)
        return self.server.create_session(
            channel=channel.name, session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def rows(self, session):
        return [json.loads(line) for line in
                session._journal.path.read_text(encoding="utf-8").splitlines()]

    def points(self, session):
        return [change["value"] for row in self.rows(session)
                for change in row["changes"]
                if change["id"].startswith("point:")]

    def assert_business_nodes(self, session):
        parent = None
        for row in self.rows(session):
            values = {change["id"]: change["value"]
                      for change in row["changes"]}
            nodes = [value for key, value in values.items()
                     if key.startswith("node:")]
            self.assertEqual(len(nodes), 1, row)
            node = nodes[0]
            self.assertEqual((node["seq"], node["parent"]),
                             (row["seq"], parent))
            current = values["current"]
            self.assertEqual(current["head"], node["nodeId"])
            self.assertEqual(values["branch:" + current["branchId"]]["head"],
                             node["nodeId"])
            parent = node["nodeId"]
        index = timeline.checked_timeline(session._journal.records)
        self.assertEqual(len(index["nodes"]), session._journal.seq)

    async def test_interactive_points_require_the_complete_terminal_batch(self):
        pending = PendingProtocol()
        session = self.create(pending)
        root = session.safe_points()["items"]
        self.assertEqual([point["kind"] for point in root], ["interactive-start"])
        first_row = self.rows(session)[0]
        ids = [change["id"] for change in first_row["changes"]]
        self.assertIn("conversation:main", ids)
        self.assertTrue(any(key.startswith("message:") for key in ids))
        first = await session.submit(request_id="r1", content="first")
        await asyncio.wait_for(pending.started.wait(), 1)
        second = await session.submit(request_id="r2", content="second")
        pending.release.set()
        self.assertEqual((await first.wait())["status"], "completed")
        self.assertEqual((await second.wait())["status"], "completed")
        self.assertEqual([point["kind"] for point in self.points(session)],
                         ["interactive-start", "interactive-turn"])
        terminal_rows = [row for row in self.rows(session)
                         if any(change["id"].startswith("turn:")
                                and change["value"].get("status") == "completed"
                                for change in row["changes"])]
        self.assertEqual(len(terminal_rows), 2)
        self.assertFalse(any(change["id"].startswith("point:")
                             for change in terminal_rows[0]["changes"]))
        self.assertTrue(any(change["id"].startswith("point:")
                            for change in terminal_rows[1]["changes"]))
        self.assert_business_nodes(session)

        stopped = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        pending = PendingProtocol()
        stopped.protocol = pending
        await stopped.submit(request_id="stop", content="stop me")
        await asyncio.wait_for(pending.started.wait(), 1)
        self.assertEqual(await stopped.cancel(), {"status": "cancelled"})
        # The terminal batch saw a pending attempt. Its later bookkeeping is
        # auxiliary and cannot retroactively turn that batch into a point.
        stopped._record_stop_unknown()
        self.assertEqual([point["kind"] for point in self.points(stopped)],
                         ["interactive-start"])
        self.assert_business_nodes(stopped)

    async def test_request_attempt_and_tool_batches_each_advance_one_node(self):
        tool = define_tool(name="fetch", description="Fetch.",
                           parameters={"type": "object"},
                           execute=lambda _context: {"answer": "value"})
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["fetch"])
        protocol = ScriptProtocol([tool_result(("fetch", "{}")),
                                   tool_result(("end", '{"done":true}'))])
        session = self.create(protocol, channel, [tool])
        result = await (await session.submit(request_id="r1", content="fetch")).wait()
        self.assertEqual(result, {"status": "completed", "output": {"done": True}})
        self.assert_business_nodes(session)
        prefixes = {change["id"].split(":")[0]
                    for row in self.rows(session) for change in row["changes"]}
        self.assertTrue({"request", "attempt", "call", "message"} <= prefixes)
        self.assertEqual([point["kind"] for point in self.points(session)],
                         ["interactive-start", "interactive-turn"])
        terminal = self.rows(session)[-1]["changes"]
        self.assertTrue(any(change["id"].startswith("call:")
                            and change["value"]["name"] == "end"
                            for change in terminal))
        self.assertTrue(any(change["id"].startswith("message:")
                            and change["value"].get("role") == "tool"
                            for change in terminal))
        self.assertTrue(any(change["id"].startswith("point:")
                            for change in terminal))

    async def test_workflow_only_explicit_save_can_mark_a_checkpoint(self):
        started, release = asyncio.Event(), asyncio.Event()

        class GatedScript(ScriptProtocol):
            async def _stream(self):
                if self.calls == 1:
                    started.set()
                    await release.wait()
                yield dict(self._results.pop(0))

        async def advance(checkpoint, ctx):
            if checkpoint["saved"]:
                ctx.finish(checkpoint["saved"]["2"])
                return
            sampling = asyncio.create_task(ctx.request("direct", "probe", "ask"))
            await asyncio.wait_for(started.wait(), 1)
            ctx.save({"pending": True})
            release.set()
            await sampling
            candidate = await ctx.investigate("lookup", "probe", "find")
            ctx.save(candidate)

        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe.",
                "end": {"type": "object"}}}},
            initial=lambda content: {"input": content}, advance=advance)
        protocol = GatedScript([text_result("cached"),
                                tool_result(("end", '{"answer":"found"}'))])
        session = self.create(protocol, channel)
        self.assertEqual(self.points(session), [])
        result = await (await session.submit(request_id="r1", content="question")).wait()
        self.assertEqual(result, {"status": "completed",
                                  "output": {"answer": "found"}})
        self.assert_business_nodes(session)
        points = self.points(session)
        self.assertEqual([point["kind"] for point in points],
                         ["workflow-start", "workflow-checkpoint"])
        rows = self.rows(session)
        point_rows = [row for row in rows
                      if any(change["id"].startswith("point:")
                             for change in row["changes"])]
        first_values = {change["id"]: change["value"]
                        for change in point_rows[0]["changes"]}
        self.assertIn("input:r1", first_values)
        self.assertEqual(first_values["workflow"]["state"], {"input": "question"})
        save_values = {change["id"]: change["value"]
                       for change in point_rows[1]["changes"]}
        self.assertEqual(save_values["workflow"]["saved"]["2"], {"answer": "found"})
        self.assertFalse(any(change["id"].startswith("point:")
                             for change in rows[-1]["changes"]))
        self.assertNotEqual(session._journal.records["current"]["head"],
                            points[-1]["nodeId"], "finish advances a node only")

    async def test_real_record_too_large_leaves_head_and_admission_unchanged(self):
        session = self.create()
        before = dict(session._journal.records)
        rows = self.rows(session)
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="large", content="x" * (1024 * 1024))
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("record-too-large", 413))
        self.assertEqual(session._journal.records, before)
        self.assertEqual(self.rows(session), rows)
        self.assertEqual(session._journal.seq, 1)
        self.assertEqual(session._submissions, {})
        self.assertEqual(session._history(), [before[key] for key in before
                                            if key.startswith("message:")])
        with self.assertRaises(ServiceError) as raised:
            session._append([{"id": "current", "value": {
                "branchId": "unrelated", "head": "unrelated"}}])
        self.assertEqual(raised.exception.code, "invalid-change")
        self.assertEqual(session._journal.records, before)
        self.assertEqual(self.rows(session), rows)
        result = await (await session.submit(request_id="large", content="fits")).wait()
        self.assertEqual(result["status"], "completed")
        self.assert_business_nodes(session)

    async def test_cold_safe_points_match_and_original_rewind_adds_no_node(self):
        session = self.create()
        for request_id in ("r1", "r2"):
            self.assertEqual((await (await session.submit(
                request_id=request_id, content=request_id)).wait())["status"],
                "completed")
        expected = session.safe_points()
        await self.server.close()
        self.server = None
        protocol = FakeProtocol()
        reopened = self.create(protocol, session_id=session.session_id)
        self.assertEqual(reopened.safe_points(), expected)
        nodes = {key: value for key, value in reopened._journal.records.items()
                 if key.startswith("node:")}
        receipt = reopened.rewind(
            operation_id="rewind", point_id=expected["items"][1]["pointId"],
            expected_head=expected["branch"])
        self.assertTrue(receipt["created"])
        self.assertEqual({key: value for key, value in reopened._journal.records.items()
                          if key.startswith("node:")}, nodes)
        self.assertEqual([change["id"].split(":")[0]
                          for change in self.rows(reopened)[-1]["changes"]],
                         ["branch", "branch", "current", "rewind"])
        listed = reopened.safe_points()["items"]
        self.assertEqual([item["pointId"] for item in listed],
                         [item["pointId"] for item in expected["items"][:2]])
        self.assertEqual(protocol.calls, 0)
        await self.server.close()
        self.server = None
        reopened = self.create(protocol, session_id=session.session_id)
        again = reopened.rewind(
            operation_id="rewind", point_id=expected["items"][1]["pointId"],
            expected_head=expected["branch"])
        self.assertEqual(again, {**receipt, "created": False})
