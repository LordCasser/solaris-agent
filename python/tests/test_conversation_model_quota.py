"""One conversation's channel `maxModelCalls` covers its own answers, asks and summaries.

A delegated child is a conversation of its own: every answer it runs, the ask
it issues and the summary sampled for one of its answers spend the same
channel ceiling an investigation or a loop round spends. The check runs before
a round is frozen and before a summary attempt is dispatched, so an exhausted
conversation costs zero provider calls. Its owner keeps an observable terminal:
the child closes as `failed/model-limit` while the input that admitted it
decides what comes next, and an investigation — whose conversation has no
external terminal of its own — fails its whole input. A quota fixed on the
input selection stays a separate, tree-wide `model-call-limit`.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (ModelError, create_agent_server, define_tool,
                           define_workflow_channel)
from solaris_agent.core.conversation.delegation.message import ASK_INSTRUCTION
from solaris_agent.core.execution.tree_quota import take_model_call
from solaris_agent.errors import ServiceError
from solaris_agent.records import checkpoint

from .fakes import PRINCIPAL, PROVIDER
from .test_compaction_trigger import PROVIDER as TIGHT
from .test_compaction_trigger import SHORT_SUMMARY, ScriptedProtocol
from .test_delegation import (CHILD_MARKER, PARENT_ID, PARENT_MARKER, Lane,
                              RouterProtocol, create_call)
from .test_workflow import END_SCHEMA, FETCH_SCHEMA, tool_result

BULK = "x" * 6000
STEP = "x" * 12000
HOST = 8
# A window wide enough that the local estimate still fits after three large
# steps, so only the endpoint's own `context-overflow` opens the compaction.
WINDOW = {"id": "prov", "type": "chat-completions",
          "baseUrl": "https://example.invalid/v1",
          "auth": {"scheme": "bearer", "credentialRef": "key"},
          "models": [{"id": "text", "contextTokens": 16000,
                      "maxOutputTokens": 200}]}


def end_call(answer="found"):
    """One scripted `end` result."""
    return tool_result(("end", json.dumps({"answer": answer})))


def fetch_call(q="a"):
    """One scripted `fetch` result."""
    return tool_result(("fetch", json.dumps({"q": q})))


def ask_parent(content="status?"):
    """A scripted ask of the caller's own parent conversation."""
    def build(request):
        parent = PARENT_ID.search(
            request["payload"]["messages"][0]["content"]).group(1)
        return tool_result(("conversation_message",
                            json.dumps({"mode": "ask", "conversationId": parent,
                                        "content": content})))
    return build


def question_of(request):
    """The question one payload asks, or None when it is not an ask sample."""
    messages = request["payload"]["messages"]
    if len(messages) >= 2 and messages[-2].get("content") == ASK_INSTRUCTION:
        return messages[-1]["content"]
    return None


def requests_of(session, *, purpose=None, conversation_key=None):
    """Committed request records of one session, optionally narrowed."""
    found = []
    for key, value in session._journal.records.items():
        if not key.startswith("request:") or not isinstance(value, dict):
            continue
        if purpose is not None and value.get("purpose") != purpose:
            continue
        if (conversation_key is not None
                and (value.get("owner") or {}).get("conversationKey")
                != conversation_key):
            continue
        found.append(value)
    return found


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
    return [attempt
            for request in requests_of(session, conversation_key=conversation_key)
            for attempt in attempts_of(
                session, _ref_of(session, request))]


def _ref_of(session, request):
    """The journal reference of one committed request record."""
    for key, value in session._journal.records.items():
        if key.startswith("request:") and value is request:
            return key[len("request:"):]
    raise AssertionError("request record is not in the journal")


def child_records(session):
    """The delegated child conversation records of one session."""
    return [value for key, value in session._journal.records.items()
            if key.startswith("conversation:child:")]


class ChildScopeTests(unittest.TestCase):
    """A child's own rounds are charged, and nothing of another conversation is."""

    def carrier(self, records, ceiling, key="conversation:child:t:probe"):
        """The two facts `take_model_call` reads: journal, channel, identity."""
        return SimpleNamespace(
            channel=SimpleNamespace(limits={"maxModelCalls": ceiling}),
            _journal=SimpleNamespace(records=records),
            conversation={"key": key}, turn_id="ct")

    def record(self, key="conversation:child:t:probe", origin="child-workflow",
               *purposes):
        """One conversation's committed requests, one attempt each."""
        records = {}
        for index, purpose in enumerate(purposes):
            reference = f"{origin}-{index}"
            records["request:" + reference] = {
                "purpose": purpose, "origin": origin,
                "owner": {"submissionId": "r1",
                          "conversationKey": key, "turnId": "ct"}}
            records["attempt:" + reference + ":1"] = {"number": 1,
                                                      "status": "succeeded"}
        return records

    def charge(self, records, ceiling, key="conversation:child:t:probe"):
        """Take one child conversation's next model call at this ceiling."""
        take_model_call(self.carrier(records, ceiling, key),
                        {"requestId": "r1", "turnId": "ct"})

    def test_child_answer_ask_and_summary_are_one_conversation_budget(self):
        records = self.record("conversation:child:t:probe", "child-workflow",
                              "answer", "summary", "ask")
        with self.assertRaises(ServiceError) as raised:
            self.charge(records, 3)
        self.assertEqual(raised.exception.code, "model-limit")
        self.charge(records, 4)

    def test_another_conversation_spend_is_not_charged(self):
        records = self.record("conversation:child:t:other", "child-loop",
                              "answer", "answer", "ask")
        self.charge(records, 1)

    def test_a_frozen_summary_charges_nothing_until_it_dispatches(self):
        records = self.record("conversation:child:t:probe", "child-workflow",
                              "answer")
        records["request:frozen-summary"] = {
            "purpose": "summary", "origin": "child-workflow",
            "owner": {"submissionId": "r1",
                      "conversationKey": "conversation:child:t:probe",
                      "turnId": "ct"}}
        # 已冻结未派发:没有 attempt,不占额度。
        self.charge(records, 2)
        records["attempt:frozen-summary:1"] = {"number": 1,
                                               "status": "failed",
                                               "error": {"code": "stop-unknown"}}
        # 恢复接手后同一条 attempt 只计一次,不会因为再读一次而重复扣。
        with self.assertRaises(ServiceError) as raised:
            self.charge(records, 2)
        self.assertEqual(raised.exception.code, "model-limit")
        self.charge(records, 3)


class ConversationModelQuotaTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-model-quota-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _channel(self, limits, *, configuration=None):
        """One workflow channel whose investigation and target both delegate."""
        return define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": PARENT_MARKER,
                "tools": ["fetch"], "end": END_SCHEMA}}},
            initial=lambda content: {"question": content}, advance=self.advance,
            limits=limits, configuration=configuration,
            delegation={"maxGeneration": 2, "maxChildren": 4,
                        "targets": {"probe": {
                            "model": "prov/text", "instructions": CHILD_MARKER,
                            "tools": ["fetch"], "end": END_SCHEMA}}})

    async def advance(self, _state, ctx):
        ctx.finish(await ctx.investigate("lookup", "probe", "material"))

    def _open(self, protocol, channel, *, provider=PROVIDER, body="D"):
        """One server over the channel, with a fetch tool of the chosen size."""
        def fetch(_context):
            return {"data": body}
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[provider],
            registered_tools=[define_tool(name="fetch", description="Fetch.",
                                          parameters=FETCH_SCHEMA,
                                          execute=fetch)],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="flow",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _configure(self, session, **limits):
        branch = session._journal.records["current"]["branchId"]
        session.configure({"limits": limits}, branch_id=branch)

    async def test_child_answers_stop_at_the_child_ceiling(self):
        """Two answers spend the child's ceiling; a third never dispatches."""

        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("child"), end_call("parent")]),
            CHILD_MARKER: Lane([fetch_call("a"), fetch_call("b"),
                                end_call("child")]),
        })
        session = self._open(protocol, self._channel({"maxModelCalls": 2}))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": {"answer": "parent"}})

        [child] = child_records(session)
        self.assertEqual((child["status"], child["code"]), ("failed", "model-limit"))
        # 被拒的第 3 轮没有冻结请求:child 只有两轮 answer;provider 收到父级
        # 两轮、child 两轮,共四次。
        answers = requests_of(session, purpose="answer",
                              conversation_key=child["key"])
        self.assertEqual(len(answers), 2)
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(len(charged_attempts(session, child["key"])), 2)

    async def test_child_ask_spends_the_same_ceiling(self):
        """The child's own answers exhaust it, so its ask never samples."""

        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("child"), end_call("parent")]),
            CHILD_MARKER: Lane([fetch_call("a"), ask_parent()]),
        })
        session = self._open(protocol, self._channel({"maxModelCalls": 2}))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": {"answer": "parent"}})

        [child] = child_records(session)
        self.assertEqual((child["status"], child["code"]), ("failed", "model-limit"))
        # ask 与两轮 answer 同一本账:第 2 轮 answer 已用满,ask 不冻结、不外呼。
        self.assertEqual(requests_of(session, purpose="ask"), [])
        self.assertEqual([request for request in protocol.requests
                          if question_of(request) is not None], [])
        ask = next(value for name, value in session._journal.records.items()
                   if name.startswith("call:") and isinstance(value, dict)
                   and value.get("name") == "conversation_message")
        self.assertEqual((ask["status"], ask["error"]["code"]),
                         ("not-executed", "model-limit"))
        self.assertEqual(len(charged_attempts(session, child["key"])), 2)

    async def test_investigation_summary_attempt_is_refused_at_the_ceiling(self):
        """An endpoint overflow may not buy a fifth call from the ceiling."""

        protocol = ScriptedProtocol([fetch_call(str(index)) for index in range(3)]
                                    + [ModelError("context-overflow"),
                                       SHORT_SUMMARY, end_call("late")])
        session = self._open(protocol, self._channel({"maxModelCalls": 4}),
                             provider=WINDOW, body=STEP)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-limit"})
        # 摘要 attempt 在冻结/采样之前被拒:没有第 5 次 provider 调用。
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(requests_of(session, purpose="summary"), [])
        key = checkpoint.investigation_key("lookup", "")
        self.assertEqual(len(charged_attempts(session, key)), 4)
        entry = session._journal.records["workflow"]["investigations"]["lookup"]
        self.assertEqual((entry["status"], entry["code"]),
                         ("failed", "model-limit"))

    async def test_compaction_replacement_cannot_exceed_the_ceiling(self):
        """The summary spends the last call, so its replacement never dispatches."""

        protocol = ScriptedProtocol([fetch_call(str(index)) for index in range(3)]
                                    + [SHORT_SUMMARY, end_call("late")])
        session = self._open(protocol, self._channel({"maxModelCalls": 4}),
                             provider=TIGHT, body=BULK)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-limit"})
        # 三次 answer 加这次摘要 attempt 正好用满:替换请求不派发。
        self.assertEqual(len(protocol.requests), 4)
        self.assertEqual(len(requests_of(session, purpose="summary")), 1)
        key = checkpoint.investigation_key("lookup", "")
        self.assertEqual(len(charged_attempts(session, key)), 4)
        # 替换请求已采用但从未派发:没有 attempt,也没有第 5 次外呼。
        [span] = [value for key, value in session._journal.records.items()
                  if key.startswith("compaction:")]
        self.assertEqual(attempts_of(session, span["replacement"]), [])
        entry = session._journal.records["workflow"]["investigations"]["lookup"]
        self.assertEqual((entry["status"], entry["code"]),
                         ("failed", "model-limit"))

    async def test_summary_retry_stops_at_the_ceiling(self):
        """The second attempt of one frozen summary is still a new call."""

        protocol = ScriptedProtocol([fetch_call(str(index)) for index in range(3)]
                                    + [ModelError("transport"), SHORT_SUMMARY,
                                       end_call("late")])
        session = self._open(protocol, self._channel({"maxModelCalls": 4}),
                             provider=TIGHT, body=BULK)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-limit"})
        # 第一次 attempt 用满额度并失败;重发不再冻结新请求,也不外呼。
        self.assertEqual(len(protocol.requests), 4)
        [summary] = requests_of(session, purpose="summary")
        self.assertEqual([attempt["number"] for attempt
                          in attempts_of(session, _ref_of(session, summary))], [1])
        self.assertFalse([value for key, value in session._journal.records.items()
                          if key.startswith("compaction:")
                          and isinstance(value, dict) and "replacement" in value])
        entry = session._journal.records["workflow"]["investigations"]["lookup"]
        self.assertEqual((entry["status"], entry["code"]),
                         ("failed", "model-limit"))

    async def test_summary_retry_charges_one_attempt_and_no_more(self):
        """A transport retry is a second attempt, not a second charge for one."""

        protocol = ScriptedProtocol(
            [fetch_call(str(index)) for index in range(3)]
            + [ModelError("transport"), SHORT_SUMMARY, end_call("found")])
        session = self._open(protocol, self._channel({"maxModelCalls": 6}),
                             provider=TIGHT, body=BULK)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": {"answer": "found"}})

        key = checkpoint.investigation_key("lookup", "")
        [summary] = requests_of(session, purpose="summary")
        ref = _ref_of(session, summary)
        numbers = [attempt["number"] for attempt in attempts_of(session, ref)]
        self.assertEqual(numbers, [1, 2])
        # 三次 answer、两次摘要 attempt、一次 replacement:每条 attempt 只计一次。
        self.assertEqual(len(protocol.requests), 6)
        self.assertEqual(len(charged_attempts(session, key)), 6)

    async def test_selection_quota_stays_a_tree_wide_failure(self):
        """A quota fixed on the input selection is the other code, whole input."""

        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("child"), end_call("parent")]),
            CHILD_MARKER: Lane([fetch_call("a"), fetch_call("b"),
                                end_call("child")]),
        })
        channel = self._channel(
            {"maxModelCalls": HOST},
            configuration={"limits": {"maxModelCalls": {"min": 1, "max": HOST}}})
        session = self._open(protocol, channel)
        self._configure(session, maxModelCalls=2)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-call-limit"})
        [child] = child_records(session)
        # 整棵树超额:child 随输入收尾为 cancelled,码仍是树级 model-call-limit。
        self.assertEqual((child["status"], child["code"]),
                         ("cancelled", "model-call-limit"))
        # 共享额度按整棵树计:父级一处 create、child 一处 answer 之后即耗尽。
        self.assertEqual(len(protocol.requests), 2)


if __name__ == "__main__":
    unittest.main()
