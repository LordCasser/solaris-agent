"""An ask spends the sender conversation's own `maxModelCalls` ceiling.

`purpose=ask` belongs to the sender's conversation, submission and turn, so
the frozen request is charged against the sender's channel ceiling in the
same synchronous window that freezes it. Over the ceiling the whole input
fails (`model-limit`) before anything is written and before the provider is
reached; recovering an already frozen ask never charges it twice.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (ServiceError, define_interactive_channel,
                           define_workflow_channel)
from solaris_agent.core.conversation.delegation.message import ASK_INSTRUCTION
from solaris_agent.core.execution.tree_quota import take_model_call
from solaris_agent.records import checkpoint

from .fakes import PRINCIPAL, make_interactive_server
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child)
from .test_workflow import END_SCHEMA, ScriptProtocol, text_result, tool_result


def end_call(answer="found"):
    """One scripted `end` result."""
    return tool_result(("end", json.dumps({"answer": answer})))


def question_of(request):
    """The question one payload asks, or None when it is not an ask sample."""
    messages = request["payload"]["messages"]
    if len(messages) >= 2 and messages[-2].get("content") == ASK_INSTRUCTION:
        return messages[-1]["content"]
    return None


class AskAwareRouter(RouterProtocol):
    """Route by lane, and serve every ask sample from one explicit answer.

    An ask request carries the target's own model and instructions, so it
    would otherwise reach that target's lane and consume its script. `gate`
    holds the sample in flight for the recovery case.
    """

    def __init__(self, lanes, *, answer="nested", gate=None):
        super().__init__(lanes)
        self.answer = answer
        self.gate = gate
        self.asks = []
        self.started = asyncio.Event()

    def stream(self, request):
        question = question_of(request)
        if question is None:
            return super().stream(request)
        self.calls += 1
        self.requests.append(request)
        self.asks.append(question)
        return self._answer()

    async def _answer(self):
        self.started.set()
        if self.gate is not None:
            await self.gate.wait()
        yield text_result(self.answer)


def requests_of(session):
    """Every committed request record of one session."""
    return [value for key, value in session._journal.records.items()
            if key.startswith("request:") and isinstance(value, dict)]


def attempts_of(session, request_ref):
    """The attempt records of one frozen request, whatever key form they use."""
    prefix = "attempt:" + request_ref
    found = []
    for key, value in session._journal.records.items():
        if not key.startswith(prefix):
            continue
        rest = key[len(prefix):]
        if rest == "" or (rest.startswith(":") and rest[1:].isdigit()):
            found.append(value)
    return found


def charged_attempts(session, conversation_key):
    """Attempts spent by one conversation's own answer, summary and ask work."""
    records = session._journal.records
    return [attempt for name, value in records.items()
            if name.startswith("request:") and isinstance(value, dict)
            and value.get("owner", {}).get("conversationKey") == conversation_key
            for attempt in attempts_of(session, name[len("request:"):])]


class SharedCeilingTests(unittest.TestCase):
    """The channel ceiling is one budget per conversation and per attempt."""

    def carrier(self, records, ceiling):
        return SimpleNamespace(
            channel=SimpleNamespace(limits={"maxModelCalls": ceiling}),
            _journal=SimpleNamespace(records=records),
            conversation={"key": checkpoint.investigation_key("lookup", "")},
            turn_id="t")

    def record(self, *purposes):
        key = checkpoint.investigation_key("lookup", "")
        records = {"turn:t": {"requestId": "r1"}}
        for index, purpose in enumerate(purposes):
            reference = purpose + str(index)
            records["request:" + reference] = {
                "purpose": purpose, "origin": "investigation",
                "owner": {"submissionId": "r1",
                          "conversationKey": key, "turnId": "t"}}
            records["attempt:" + reference + ":1"] = {"number": 1,
                                                      "status": "pending"}
        return records

    def charge(self, records, ceiling):
        take_model_call(self.carrier(records, ceiling),
                        {"requestId": "r1", "turnId": "t"})

    def test_answer_summary_and_ask_are_one_conversation_budget(self):
        records = self.record("answer", "summary", "ask")
        with self.assertRaises(ServiceError) as raised:
            self.charge(records, 3)
        self.assertEqual(raised.exception.code, "model-limit")
        self.charge(records, 4)

    def test_undeclared_ceiling_charges_nothing(self):
        self.charge(self.record("answer", "summary", "ask"), None)


class AskTurnQuotaTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-ask-quota-")
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def channel(self, limits, advance, *, version="1"):
        """One workflow channel whose investigation and child both delegate."""
        return define_workflow_channel(
            name="flow", version=version,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": PARENT_MARKER,
                "end": END_SCHEMA}}},
            initial=lambda _content: {}, advance=advance,
            delegation=DELEGATION, limits=limits)

    def open(self, channel, protocol, *, data_dir=None, session_id=None):
        server = make_interactive_server(
            data_dir or Path(self.temp.name) / str(uuid4()), protocol,
            channels=[channel])
        self.servers.append(server)
        return server.create_session(channel=channel.name,
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    async def test_ask_over_the_sender_ceiling_fails_the_whole_input(self):
        """The answer round that issues the ask already spent the ceiling."""

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        protocol = AskAwareRouter({
            PARENT_MARKER: Lane([create_call("a"),
                                 message_call("ask", "status?")]),
            CHILD_MARKER: Lane([end_call("child")]),
        })
        session = self.open(self.channel({"maxModelCalls": 2}, advance),
                            protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-limit"})
        records = session._journal.records
        # 零冻结:只有两轮 answer 请求与各自的 attempt。
        self.assertEqual([request.get("purpose") for request in requests_of(session)],
                         ["answer", "answer"])
        self.assertEqual(len([name for name in records
                              if name.startswith("attempt:")]), 2)
        # provider 对 ask 零调用;回执按输入收束原因闭合。
        self.assertEqual(protocol.asks, [])
        ask = next(value for name, value in records.items()
                   if name.startswith("call:")
                   and value.get("name") == "conversation_message")
        self.assertEqual((ask["status"], ask["error"]["code"]),
                         ("not-executed", "model-limit"))

    async def test_ask_spends_the_last_allowance_and_blocks_the_next_round(self):
        """The ask's own attempt is the conversation's last model call."""

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        protocol = AskAwareRouter({
            # A third round is offered, so only counting the ask keeps it out.
            PARENT_MARKER: Lane([create_call("a"),
                                 message_call("ask", "status?"),
                                 end_call("parent")]),
            CHILD_MARKER: Lane([end_call("child")]),
        })
        session = self.open(self.channel({"maxModelCalls": 3}, advance),
                            protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-limit"})
        records = session._journal.records
        [ask] = [request for request in requests_of(session)
                 if request.get("purpose") == "ask"]
        owner, source = ask["owner"], ask["historySource"]
        self.assertEqual(owner["submissionId"], "r1")
        self.assertEqual(records[owner["conversationKey"]]["key"],
                         owner["conversationKey"])
        # 归属发送方而不是被问的目标。
        self.assertNotEqual(owner["conversationKey"], source["conversationKey"])
        [ask_ref] = [name[len("request:"):] for name, value in records.items()
                     if name.startswith("request:") and value is ask]
        self.assertEqual(len(attempts_of(session, ask_ref)), 1)
        self.assertEqual(protocol.asks, ["status?"])
        # ask 与两轮 answer 一起占用同一 conversation 额度(child 的 answer
        # 属另一 conversation,不计入),因此下一轮 answer 被拒。
        self.assertEqual(len(charged_attempts(session, owner["conversationKey"])),
                         3)
        entry = records["workflow"]["investigations"]["lookup"]
        self.assertEqual((entry["status"], entry["code"]),
                         ("failed", "model-limit"))

    async def test_interactive_ask_without_a_channel_ceiling_is_unchanged(self):
        """No declared `maxModelCalls` leaves the ask uncharged."""
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        protocol = AskAwareRouter({
            PARENT_MARKER: Lane([create_call("a"),
                                 message_call("ask", "status?"),
                                 text_result("done")]),
            CHILD_MARKER: Lane([end_call("child")]),
        })
        session = self.open(channel, protocol)
        self.assertIsNone(session.channel.limits.get("maxModelCalls"))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "done"})
        self.assertEqual(protocol.asks, ["status?"])
        [receipt] = [json.loads(message["content"])
                     for message in session.messages(limit=200)["messages"]
                     if message.get("role") == "tool"
                     and message.get("name") == "conversation_message"]
        self.assertEqual(receipt, {"answer": "nested"})

    async def test_recovery_does_not_charge_the_frozen_ask_again(self):
        """A cold reopen resumes the run, never the frozen ask."""
        gate = asyncio.Event()

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        directory = Path(self.temp.name) / "cold-ask-quota"
        protocol = AskAwareRouter({
            # The observe wait makes the child's completion the ask's premise,
            # so the reopened session only ever re-drives the investigation.
            PARENT_MARKER: Lane([create_call("a"), observe_child(),
                                 message_call("ask", "status?")]),
            CHILD_MARKER: Lane([end_call("child")]),
        }, gate=gate)
        limits = {"maxModelCalls": 8}
        session = self.open(self.channel(limits, advance), protocol,
                            data_dir=directory)
        await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        [key] = [name for name, value in session._journal.records.items()
                 if name.startswith("request:")
                 and value.get("purpose") == "ask"]
        ask_ref = key[len("request:"):]
        original = session._journal.records[key]
        [pending] = attempts_of(session, ask_ref)
        self.assertEqual(pending["status"], "pending")
        await self.servers[-1].close()
        self.servers.pop()
        cold = ScriptProtocol([end_call("resumed")])
        restored = self.open(self.channel(limits, advance), cold,
                             data_dir=directory,
                             session_id=session.session_id)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="ignored")
        self.assertEqual(await asyncio.wait_for(resumed.wait(), 2),
                         {"status": "completed",
                          "output": {"answer": "resumed"}})
        # 已冻结的 ask 只有一个版本、一条 attempt:不重冻结、不重采样、不重扣。
        self.assertEqual(restored._journal.records[key], original)
        self.assertEqual(len(restored._journal.versions(key)), 1)
        [charged] = attempts_of(restored, ask_ref)
        self.assertEqual((charged["number"], charged["status"],
                          charged["error"]["code"]),
                         (pending["number"], "failed", "stop-unknown"))
        # 三轮 answer、这次 ask、重启后一轮 answer:ask 只占一次额度。
        self.assertEqual(len(charged_attempts(restored,
                                              original["owner"]["conversationKey"])),
                         5)
        self.assertEqual(cold.calls, 1)
        self.assertEqual([request for request in cold.requests
                          if question_of(request) is not None], [])


if __name__ == "__main__":
    unittest.main()
