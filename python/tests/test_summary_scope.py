"""A frozen summary serves its own conversation and turn, not its input.

`compaction.unfinished` decides whether a crash left a summary to resume. One
input runs several conversations — the main turn, its delegated children,
workflow investigations — and each freezes answer requests of its own. A later
answer elsewhere in that input says nothing about this position, so it must not
retire the summary; only the same conversation's later answer does.
"""

import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool)
from solaris_agent.core.conversation import RECORD_KEY
from solaris_agent.core.execution import compaction

from .fakes import PRINCIPAL
from .test_compaction_trigger import (PROVIDER, QUESTION, SHORT_SUMMARY, TOOL_TEXT,
                                      ScriptedProtocol)
from .test_delegation import (CHILD_MARKER, PARENT_MARKER, Lane, text_result,
                              tool_result)
from .test_workflow import END_SCHEMA, FETCH_SCHEMA

SUMMARY_MARKER = "<summary_task>"


def create_args(key="a"):
    """One conversation_create tool call for the delegating parent."""
    return ("conversation_create",
            json.dumps({"key": key, "target": "probe", "material": "find it"}))


class Routed:
    """Route each dispatch to its conversation lane and announce summaries.

    The system prefix names the conversation the request belongs to, and a
    summary replaces that prefix with the compaction task, which is how the two
    axes stay apart without reading request records.
    """

    def __init__(self, lanes, on_summary=None):
        self.lanes = lanes
        self.on_summary = on_summary

    def stream(self, request):
        marker = request["payload"]["messages"][0]["content"]
        if marker.startswith(SUMMARY_MARKER):
            if self.on_summary is not None:
                self.on_summary(request)
            return self.lanes[SUMMARY_MARKER].stream(request)
        for prefix, lane in self.lanes.items():
            if prefix in marker:
                return lane.stream(request)
        raise AssertionError("unknown conversation lane: " + marker[:60])


class SummaryScopeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-summary-scope-")
        self.data_dir = Path(self._temp.name)
        self._servers = []
        self._copies = []

    async def asyncTearDown(self):
        for server in reversed(self._servers):
            await server.close()
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp.cleanup()

    @staticmethod
    def _channel(*, delegation=False):
        """The chat channel these fixtures script against."""
        options = {}
        if delegation:
            options = {"delegation": {
                "maxGeneration": 2, "maxChildren": 4,
                "targets": {"probe": {"model": "prov/text",
                                      "instructions": CHILD_MARKER,
                                      "tools": ["fetch"], "end": END_SCHEMA}}}}
        return define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["fetch"], **options)

    @staticmethod
    def _fetch(blocking):
        """The one tool both conversations call; the child's call waits."""
        async def fetch(context):
            if context["arguments"]["q"] == "child":
                await blocking.wait()
                return "child material"
            return TOOL_TEXT
        return define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch)

    def _session(self, protocol, tool, *, delegation=False, data_dir=None,
                 session_id=None):
        server = create_agent_server(
            data_dir=data_dir or self.data_dir,
            channels=[self._channel(delegation=delegation)],
            providers=[PROVIDER], registered_tools=[tool],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        self._servers.append(server)
        return server.create_session(channel="chat",
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    def _journal(self, session) -> Path:
        return self.data_dir / session.channel.name / (session.session_id + ".jsonl")

    def _cold_copy(self, session) -> Path:
        """Freeze this session's on-disk journal into a volume of its own."""
        directory = Path(tempfile.mkdtemp(prefix="solaris-summary-scope-cold-"))
        self._copies.append(directory)
        source = self._journal(session)
        target = directory / session.channel.name / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(source.read_bytes())
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts, target.with_name(target.stem + ".artifacts"))
        return directory

    async def _until(self, session, predicate, timeout=2):
        """Yield to the event loop until the journal shows the expected fact."""
        loop = asyncio.get_running_loop()
        limit = loop.time() + timeout
        while not predicate(session._journal.records):
            if loop.time() >= limit:
                self.fail("the journal never reached the expected fact")
            await asyncio.sleep(0)

    @staticmethod
    def _compactions(records):
        return [value for key, value in records.items()
                if key.startswith("compaction:")]

    @staticmethod
    def _later_requests(records, summary_ref):
        """Every answer request a conversation committed after one summary.

        A conversation's own round can only move on once its summary attempt
        ended; a later answer while that summary is still the newest request of
        its conversation is therefore another conversation's round.
        """
        seen = False
        found = []
        for key, value in records.items():
            if key == "request:" + summary_ref:
                seen = True
            elif (seen and key.startswith("request:")
                    and value.get("purpose") in ("answer", "summary")):
                found.append(key[len("request:"):])
        return found

    @staticmethod
    def _attempted(records, summary_ref):
        return any(key.startswith("attempt:" + summary_ref + ":")
                   for key in records)

    async def _in_flight_summary(self):
        """Drive one main turn until its summary dispatch is open.

        Two tool rounds put the third answer request over the budget, so the
        trigger freezes the summary request and the held stream keeps its first
        attempt pending: exactly the state a crash leaves behind.
        """
        tool = self._fetch(asyncio.Event())
        parent = Lane([tool_result(("fetch", '{"q": "p1"}')),
                       tool_result(("fetch", '{"q": "p2"}'))])
        protocol = Routed({PARENT_MARKER: parent,
                           SUMMARY_MARKER: Lane([(asyncio.Event(), SHORT_SUMMARY)])})
        session = self._session(protocol, tool)
        await session.submit(request_id="r1", content=QUESTION)
        await self._until(session, lambda records: self._compactions(records)
                          and self._attempted(
                              records, self._compactions(records)[0]["summary"]))
        [span] = self._compactions(session._journal.records)
        return session, span

    async def test_another_conversations_answer_keeps_the_summary_resumable(self):
        """A child's later answer does not retire the main turn's summary."""
        summary_sent = asyncio.Event()
        hold = asyncio.Event()           # never set: both dispatches stay open
        tool = self._fetch(summary_sent)
        parent = Lane([tool_result(("fetch", '{"q": "p1"}'), create_args()),
                       tool_result(("fetch", '{"q": "p2"}'))])
        child = Lane([tool_result(("fetch", '{"q": "child"}')),
                      (hold, text_result("late"))])
        protocol = Routed({PARENT_MARKER: parent, CHILD_MARKER: child,
                           SUMMARY_MARKER: Lane([(hold, SHORT_SUMMARY)])},
                          on_summary=lambda _request: summary_sent.set())
        session = self._session(protocol, tool, delegation=True)
        await session.submit(request_id="r1", content=QUESTION)
        await asyncio.wait_for(summary_sent.wait(), 2)

        records = session._journal.records
        [span] = self._compactions(records)
        source, summary_ref = span["source"], span["summary"]
        await self._until(session, lambda current: self._later_requests(
            current, span["summary"]))
        records = session._journal.records
        foreign = self._later_requests(records, summary_ref)
        # 复现条件:同一 input 的另一个 conversation 冻结了更晚的 answer。
        self.assertTrue(foreign)
        for ref in foreign:
            owner = records["request:" + ref]["owner"]
            self.assertEqual(owner["submissionId"], "r1")
            self.assertNotEqual(owner["conversationKey"], RECORD_KEY)

        cold = self._session(ScriptedProtocol([SHORT_SUMMARY, "continued"]), tool,
                             delegation=True, data_dir=self._cold_copy(session),
                             session_id=session.session_id)
        self.assertEqual(
            [found["source"] for found
             in compaction.unfinished(cold, cold._journal.records["input:r1"])],
            [source])
        submission = await cold.submit(request_id="r1", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "continued"})

        # A 的摘要重发 + 采用后的 replacement 续行;child 的 answer 零重采样。
        self.assertEqual(len(cold.protocol.requests), 2)
        records = cold._journal.records
        self.assertEqual(cold.protocol.requests[0]["payload"]["messages"],
                         records["request:" + summary_ref]["messages"])
        self.assertIn("replacement", records["compaction:" + source])
        replacement = records["compaction:" + source]["replacement"]
        self.assertTrue(cold.protocol.requests[1]["payload"]["messages"][1]
                        ["content"].startswith(compaction.NOTE))
        self.assertEqual(records["turn:" + records["input:r1"]["turnId"]]
                         ["responseRef"], replacement)
        self.assertEqual(cold.response(replacement)["text"], "continued")
        self.assertEqual(len(self._compactions(records)), 1)
        self.assertFalse([key for key in records
                          if key.startswith("attempt:")
                          and key.split(":")[1] in foreign
                          and key.endswith(":2")])

    async def test_another_conversations_open_position_keeps_this_one_compactable(self):
        """A foreign summary in flight leaves this conversation its own."""
        summary_sent = asyncio.Event()
        hold = asyncio.Event()           # never set: both summaries stay open
        tool = self._fetch(summary_sent)
        parent = Lane([tool_result(("fetch", '{"q": "p1"}'), create_args()),
                       tool_result(("fetch", '{"q": "p2"}'))])
        child = Lane([tool_result(("fetch", '{"q": "child"}')),
                      *[tool_result(("fetch", json.dumps({"q": key})))
                        for key in ("c1", "c2", "c3")]])
        protocol = Routed({PARENT_MARKER: parent, CHILD_MARKER: child,
                           SUMMARY_MARKER: Lane([(hold, SHORT_SUMMARY)] * 2)},
                          on_summary=lambda _request: summary_sent.set())
        session = self._session(protocol, tool, delegation=True)
        await session.submit(request_id="r1", content=QUESTION)
        await self._until(session, lambda records: len(self._compactions(records)) == 2)

        # 两处各自开自己的摘要:主 turn 的在途摘要不占用 child 的一次机会。
        records = session._journal.records
        spans = self._compactions(records)
        conversations = [records["request:" + span["source"]]["owner"]
                         ["conversationKey"] for span in spans]
        self.assertIn(RECORD_KEY, conversations)
        self.assertEqual(len(set(conversations)), 2)
        child_span = next(span for span in spans
                          if records["request:" + span["source"]]["owner"]
                          ["conversationKey"] != RECORD_KEY)
        self.assertTrue(records["request:" + child_span["source"]]
                        ["compactionAttempted"])
        self.assertEqual(records["turn:" + records["request:" + child_span["source"]]
                                 ["owner"]["turnId"]]["status"], "running")

    async def test_a_later_answer_in_the_same_conversation_supersedes(self):
        """The source's own conversation moves on; the summary is not resumed."""
        session, span = await self._in_flight_summary()
        records = dict(session._journal.records)
        source = span["source"]
        answer = records["request:" + source]
        carrier = SimpleNamespace(
            _journal=SimpleNamespace(records=records),
            input_settled=lambda _request_id: False)
        record = {"requestId": "r1"}
        self.assertEqual([found["source"]
                          for found in compaction.unfinished(carrier, record)],
                         [source])

        # 同一 conversation、同一 turn 的更晚 answer:位置已前移。
        carrier._journal.records = {**records, "request:next": answer}
        self.assertEqual(compaction.unfinished(carrier, record), [])
        # 被取代的位置不再续做,也不写任何记录。
        self.assertIsNone(await compaction.resume_interrupted(carrier, record))

        # 调查 turn 被恢复替换后仍是同一逻辑范围,同样取代旧摘要。
        key = "conversation:investigation:lookup"
        owner = {**answer["owner"], "conversationKey": key, "turnId": "turn-old"}
        investigation = {
            "turn:turn-old": {"requestId": "r1"},
            "request:old": {**answer, "origin": "investigation", "owner": owner},
            "compaction:old": {**span, "source": "old", "summary": "summary"},
            "request:summary": {**records["request:" + span["summary"]],
                                "summaryFor": "old"},
        }
        replaced = {**investigation, "request:new": {
            **answer, "origin": "investigation", "owner": {**owner,
                                                           "turnId": "turn-new"}}}
        carrier._journal.records = replaced
        self.assertEqual(compaction.unfinished(carrier, record), [])

    async def test_only_the_same_conversation_and_turn_can_replace_a_summary(self):
        """Foreign answers of the same input leave the position unfinished."""
        session, span = await self._in_flight_summary()
        records = dict(session._journal.records)
        source = span["source"]
        answer = records["request:" + source]
        carrier = SimpleNamespace(
            _journal=SimpleNamespace(records=records),
            input_settled=lambda _request_id: False)
        record = {"requestId": "r1"}
        owner = answer["owner"]
        self.assertEqual(owner["conversationKey"], RECORD_KEY)

        # 同 submission 的父/兄弟对话、同 conversation 的其他 turn 范围、
        # 其他 submission 的 answer,都不属于取代范围。
        foreign = (
            {**owner, "conversationKey": "conversation:child:turn-1:sibling",
             "turnId": "turn-sibling"},
            {**owner, "turnId": "turn-other"},
            {**owner, "submissionId": "r9"},
        )
        for extra in foreign:
            with self.subTest(owner=extra):
                carrier._journal.records = {**records, "request:injected": {
                    **answer, "origin": "child-interactive", "owner": extra}}
                self.assertEqual([found["source"] for found
                                  in compaction.unfinished(carrier, record)], [source])

        # 同 conversation 同 submission 的非 answer 请求同样不取代。
        for purpose in ("summary", "ask"):
            with self.subTest(purpose=purpose):
                carrier._journal.records = {**records, "request:injected": {
                    **answer, "purpose": purpose}}
                self.assertEqual([found["source"] for found
                                  in compaction.unfinished(carrier, record)], [source])


if __name__ == "__main__":
    unittest.main()
