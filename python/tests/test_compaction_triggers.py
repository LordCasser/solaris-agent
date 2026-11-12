"""One compaction opportunity for local budget and endpoint overflow.

Workflow investigations and delegated children use that same entry. Summary
attempts spend the investigation's existing model ceiling; they do not open
an input-tree quota.
"""

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (ModelError, create_agent_server,
                           define_interactive_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.core.execution.workflow.investigation import take_model_call
from solaris_agent.errors import ServiceError
from solaris_agent.records import checkpoint

from .fakes import PRINCIPAL
from .test_compaction_trigger import (MATERIAL, PROVIDER, QUESTION, REPLY,
                                      SHORT_SUMMARY, SUMMARY, TOOL_TEXT,
                                      ScriptedProtocol)
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, text_result,
                              tool_result)
from .test_workflow import END_SCHEMA, FETCH_SCHEMA

OVERFLOW = ModelError("context-overflow")
TAIL = "z" * 7000


class RaisingLane(Lane):
    """Lane that can yield a scripted provider error instead of a result."""

    async def _stream(self, gate, result):
        if gate is not None:
            await gate.wait()
        if isinstance(result, Exception):
            raise result
        yield dict(result)


class OverflowTriggerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-overflow-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _session(self, protocol):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _requests(self, session):
        latest = {}
        path = self.data_dir / session.channel.name / (session.session_id + ".jsonl")
        for line in path.read_text(encoding="utf-8").splitlines():
            for change in json.loads(line)["changes"]:
                if change["id"].startswith("request:"):
                    latest[change["id"]] = change["value"]
        return latest

    def _summaries(self, session, *, origin=None):
        return [value for value in self._requests(session).values()
                if value.get("purpose") == "summary"
                and (origin is None or value.get("origin") == origin)]

    def _compactions(self, session):
        found = {}
        path = self.data_dir / session.channel.name / (session.session_id + ".jsonl")
        for line in path.read_text(encoding="utf-8").splitlines():
            for change in json.loads(line)["changes"]:
                if change["id"].startswith("compaction:"):
                    found[change["id"]] = change["value"]
        return found

    async def test_endpoint_overflow_compacts_once_then_succeeds(self):
        protocol = ScriptedProtocol(["ok", OVERFLOW, SUMMARY, "done"])
        session = self._session(protocol)
        first = await session.submit(request_id="r1", content="q1")
        self.assertEqual(await first.wait(), {"status": "completed", "output": "ok"})
        second = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(len(self._summaries(session)), 1)
        self.assertEqual(len(self._compactions(session)), 1)
        self.assertTrue(protocol.requests[-1]["payload"]["messages"][1]["content"]
                        .startswith("此摘要仅描述被替换历史"))

    async def test_second_overflow_is_context_budget_without_another_summary(self):
        protocol = ScriptedProtocol(["ok", OVERFLOW, SUMMARY, OVERFLOW])
        session = self._session(protocol)
        await (await session.submit(request_id="r1", content="q1")).wait()
        second = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await second.wait(),
                         {"status": "failed", "code": "context-budget", "retryable": False})
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(len(self._summaries(session)), 1)
        self.assertEqual(len(self._compactions(session)), 1)
        adopted = [value for value in self._compactions(session).values()
                   if "replacement" in value]
        self.assertEqual(len(adopted), 1)
        replacement = self._requests(session)["request:" + adopted[0]["replacement"]]
        self.assertTrue(replacement["compactionAttempted"])
        failed = [value for key, value in session._journal.records.items()
                  if key.startswith("attempt:" + adopted[0]["replacement"])
                  and value["status"] == "failed"]
        self.assertEqual([item["error"]["code"] for item in failed],
                         ["context-overflow"])

    async def test_budget_and_overflow_share_one_summary(self):
        protocol = ScriptedProtocol([REPLY, SUMMARY, OVERFLOW])
        session = self._session(protocol)
        await (await session.submit(request_id="r1", content="q1")).wait()
        second = await session.submit(request_id="r2", content=QUESTION)
        self.assertEqual(await second.wait(),
                         {"status": "failed", "code": "context-budget", "retryable": False})
        self.assertEqual(len(protocol.requests), 3)
        self.assertEqual(len(self._summaries(session)), 1)
        self.assertEqual(len(self._compactions(session)), 1)

    async def test_investigation_overflow_uses_the_same_compaction(self):
        protocol = ScriptedProtocol([
            tool_result(("fetch", '{"q": "0"}')),
            tool_result(("fetch", '{"q": "1"}')),
            OVERFLOW, SHORT_SUMMARY,
            tool_result(("end", '{"answer": "found"}')),
        ])
        bodies = iter(("note", TAIL))
        session = self._investigation(protocol, lambda _context: next(bodies))
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "found"}})
        self.assertEqual(len(self._summaries(session, origin="investigation")), 1)
        self.assertEqual(len(self._compactions(session)), 1)
        self.assertEqual(sum("tools" not in request["payload"]
                             for request in protocol.requests), 1)

    async def test_child_overflow_uses_the_same_compaction(self):
        parent = Lane([create_call("a"),
                       tool_result(("conversation_observe", '{"wait": true}')),
                       text_result("done")])
        child = RaisingLane([text_result("ok"), text_result(TAIL), OVERFLOW,
                             text_result(SHORT_SUMMARY),
                             tool_result(("end", '{"answer": "found"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})

        def stream(request):
            protocol.calls += 1
            protocol.requests.append(request)
            marker = request["payload"]["messages"][0]["content"]
            # The summary request replaces the conversation prefix.
            if marker.startswith("<summary_task>"):
                return child.stream(request)
            for key, lane in protocol.lanes.items():
                if key in marker:
                    return lane.stream(request)
            raise AssertionError("unknown conversation lane")

        protocol.stream = stream
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self.server.create_session(channel="chat", session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        summaries = self._summaries(session, origin="child-interactive")
        self.assertEqual(len(summaries), 1)
        self.assertEqual(len(self._compactions(session)), 1)
        self.assertEqual(child.streams, 5)

    async def test_summary_attempt_spends_the_investigation_ceiling(self):
        protocol = ScriptedProtocol([
            *[tool_result(("fetch", json.dumps({"q": str(index)})))
              for index in range(3)],
            SHORT_SUMMARY,
            tool_result(("fetch", '{"q": "tail"}')),
            tool_result(("end", '{"answer": "late"}')),
        ])
        session = self._investigation(protocol, lambda _context: TOOL_TEXT,
                                      limits={"maxModelCalls": 5})
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "model-limit"})
        self.assertEqual(len(self._summaries(session, origin="investigation")), 1)
        self.assertEqual(len(protocol.requests), 5)

    def _investigation(self, protocol, fetch, *, limits=None):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", MATERIAL))

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch, sources=["notes"])
        channel = define_workflow_channel(
            name="workflow", version="1",
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe briefly.",
                "tools": ["fetch"], "end": END_SCHEMA}}},
            initial=lambda content: {"question": content},
            advance=advance, limits=limits)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            registered_tools=[tool], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="workflow", session_id=str(uuid4()),
                                          principal=PRINCIPAL)


class SummaryCeilingTests(unittest.TestCase):
    def test_same_turn_answer_summary_and_ask_count(self):
        key = checkpoint.investigation_key("lookup", "")
        records = {"turn:current": {"requestId": "original"}}

        def request(ref, turn, *, purpose="answer", origin="investigation",
                    conversation=key):
            records["request:" + ref] = {
                "purpose": purpose, "origin": origin,
                "owner": {"submissionId": "original",
                          "conversationKey": conversation, "turnId": turn}}
            records["attempt:" + ref + ":1"] = {
                "number": 1, "status": "succeeded"}

        request("answer", "old-one")
        request("summary", "old-one", purpose="summary")
        request("ask", "old-one", purpose="ask")
        # 委派 child 的轮次计入它自己的 conversation,而不是这个调查的。
        request("child", "child-turn", origin="child-workflow",
                conversation="conversation:child:current:probe")
        carrier = SimpleNamespace(
            session=SimpleNamespace(_turns={"current": records["turn:current"]}),
            _journal=SimpleNamespace(records=records),
            channel=SimpleNamespace(limits={"maxModelCalls": 2}),
            record_key=key, turn_id="current", conversation={"key": key})
        # The answer, the summary and the ask are one conversation's spend;
        # the child's request belongs to another conversation.
        with self.assertRaises(ServiceError) as raised:
            take_model_call(carrier, {"requestId": "original"})
        self.assertEqual(raised.exception.code, "model-limit")
        carrier.channel.limits["maxModelCalls"] = 4
        take_model_call(carrier, {"requestId": "original"})
