"""Workflow closure discards a closed investigation's pending messages.

`workflow.stage_closures` closes every active investigation of one input
terminal. A message accepted for an investigation conversation can never be
claimed once that conversation's turn closes, so the closure records it as
explicitly unprocessed in the same batch — the `discarded` shape
`delegation.message.discard_pending` already owns, exactly as a closing child
does — instead of leaving it pending on an ended turn. A successful
investigation keeps its deliverable message: that path consumes it at the
next round boundary and never reaches `stage_closures`.

The tests drive the real entries — an investigation model failure that fails
the input, the `session.cancel` stop decision, and a normal `end` — and read
the committed journal facts back.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ModelError, create_agent_server, define_workflow_channel
from solaris_agent.session import branches

from .fakes import PROVIDER, PRINCIPAL
from .test_completion_material_auth import create_deep
from .test_delegation import Lane, RouterProtocol, tool_result
from .test_send_material_sources import query_call, query_tool, send_to_parent

INVESTIGATION_MARKER = "Investigate one path."
CHILD_MARKER = "Dig deeper."
END = tool_result(("end", '{"answer": "ok"}'))
INTERNAL = "Internal message from conversation"
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"deep": {"model": "prov/text",
                                   "instructions": CHILD_MARKER,
                                   "end": END_SCHEMA}}}


class FailingLane:
    """An investigation lane that creates its child, then fails one round.

    The failure waits behind the gate so the child's message is accepted while
    the investigation is parked inside that round: the message is pending at
    the moment its receiver fails.
    """

    def __init__(self, gate, error):
        self.gate = gate
        self.error = error
        self.streams = 0

    def stream(self, _request):
        self.streams += 1
        return self._stream(self.streams)

    async def _stream(self, number):
        if number == 1:
            yield create_deep("g")
            return
        await self.gate.wait()
        raise self.error


class WorkflowClosedPendingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(
            prefix="solaris-workflow-pending-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def _advance(self, _state, ctx):
        ctx.finish(await ctx.investigate("k", "probe", "material"))

    def _create(self, protocol):
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=self._advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": INVESTIGATION_MARKER,
                "tools": ["query"], "end": END_SCHEMA}}},
            delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[query_tool()])
        return self.server.create_session(channel="flow",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _records(self, session, prefix):
        path = self.data_dir / "flow" / (session.session_id + ".jsonl")
        latest = {}
        for row in (json.loads(line) for line in
                    path.read_text(encoding="utf-8").splitlines()):
            for change in row["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    def _batch_lines(self, session):
        """Each committed line's change list, in commit order."""
        path = self.data_dir / "flow" / (session.session_id + ".jsonl")
        return [json.loads(line)["changes"]
                for line in path.read_text(encoding="utf-8").splitlines()]

    @staticmethod
    def _message_id(session):
        [item] = session._inbox.values()
        return item["messageId"]

    @staticmethod
    def _deliveries(session):
        return [item["delivery"]
                for item in sorted(session._inbox.values(),
                                   key=lambda item: item["messageId"])]

    @staticmethod
    def _internal(carrier):
        return [entry for entry in carrier._history()
                if INTERNAL in str(entry.get("content", ""))]

    @staticmethod
    def _investigation(session):
        return session._investigations["conversation:investigation:k"]

    @staticmethod
    async def _eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    async def _start(self, *, failure=None, after_gate=END):
        """One investigation whose child sends it a message, then parks.

        The child's send is committed while the investigation's second round
        is held behind the gate: the message is pending until the test
        releases it. `after_gate` is that round's result — a plain `end`, a
        tool round whose next boundary claims the message, or (through
        `failure`) a model error that fails the input.
        """
        gate = asyncio.Event()
        investigation = (FailingLane(gate, failure) if failure is not None
                         else Lane([create_deep("g"), (gate, after_gate), END]))
        child = Lane([query_call(), send_to_parent("relay me"), END])
        session = self._create(RouterProtocol({
            INVESTIGATION_MARKER: investigation, CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="{}")
        await self._eventually(lambda: self._records(session, "inbox:"))
        self.assertEqual(self._deliveries(session), ["pending"])
        return session, submission, gate

    async def test_a_failed_input_discards_the_pending_message(self):
        session, submission, gate = await self._start(
            failure=ModelError("invalid-stream"))
        message_id = self._message_id(session)
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "failed", "code": "invalid-stream", "retryable": False})
        # 消息明确未处理,不留在已结束的 turn 上
        self.assertEqual(self._deliveries(session), ["discarded"])
        carrier = self._investigation(session)
        self.assertFalse([item for item in session._inbox.values()
                          if item["targetTurn"] == carrier.turn_id
                          and item["delivery"] == "pending"])
        self.assertEqual(session._turns[carrier.turn_id]["status"], "failed")
        self.assertEqual(self._internal(carrier), [])
        entry = session._workflow["investigations"]["k"]
        self.assertEqual((entry["status"], entry["code"]),
                         ("failed", "invalid-stream"))
        # 丢弃与调查的 turn 关闭在同一批提交
        closing = next(line for line in self._batch_lines(session)
                       if any(change["id"] == "inbox:" + message_id
                              and change["value"]["delivery"] == "discarded"
                              for change in line))
        self.assertIn("turn:" + carrier.turn_id,
                      {change["id"] for change in closing})

    async def test_a_cancelled_input_discards_the_pending_message(self):
        session, submission, _gate = await self._start()
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "cancelled"})
        self.assertEqual(self._deliveries(session), ["discarded"])
        carrier = self._investigation(session)
        self.assertEqual(session._turns[carrier.turn_id]["status"], "failed")
        self.assertEqual(self._internal(carrier), [])
        entry = session._workflow["investigations"]["k"]
        self.assertEqual((entry["status"], entry["code"]),
                         ("failed", "cancelled"))

    async def test_a_closed_pending_message_leaves_no_open_work(self):
        session, submission, _gate = await self._start()
        await session.cancel()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "cancelled"})
        # whenIdle 的忙碌判据不再把这则消息算作待处置工作
        counts = branches.open_work(session)
        self.assertEqual(counts["pending_auxiliary"], 0)
        self.assertFalse(branches.has_open_work(counts))
        await asyncio.wait_for(session.when_idle(), 1)

    async def test_a_completed_investigation_consumes_the_deliverable_message(
            self):
        session, submission, gate = await self._start(after_gate=query_call())
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": {"answer": "ok"}})
        # 可投递消息在下一轮边界消费,成功路径不丢弃
        self.assertEqual(self._deliveries(session), ["consumed"])
        carrier = self._investigation(session)
        self.assertEqual(len(self._internal(carrier)), 1)
        entry = session._workflow["investigations"]["k"]
        self.assertEqual(entry["status"], "completed")


if __name__ == "__main__":
    unittest.main()
