"""Frozen request attribution (A16): origin, purpose and owner of every sampling.

usage-statistics「冻结请求携带执行归属」requires the frozen request record to
carry two independent attribution axes — `origin` (which execution class
initiated the sampling) and `purpose` (its sampling role: a main answer, a
summary or an internal ask) — plus `owner`, the business input it belongs to.
These cases drive real sessions of every channel kind and read the request
records their journals committed, then read the same snapshot back through the
usage and activity projections.

A request without attribution is damage, not an unknown: the writer has always
been required to record both fields, and 0.1.0 makes no promise to migrate
volumes written before them. The last class pins that decision.
"""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.core.surface import activity, snapshot, usage

from .fakes import PRINCIPAL, PROVIDER, make_interactive_server, make_server

NOW = "2026-11-03T00:00:00+00:00"
REQUEST_PREFIX = "request:"
MAIN_KEY = "conversation:main"
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
PARENT_MARKER = "Chat briefly."
CHILD_MARKER = "Probe deeply."
DELEGATION = {"maxGeneration": 1, "maxChildren": 2,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA}}}


# ----------------------------------------------------------------- (fixtures)

def text_result(text):
    """One plain completion result event."""
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(*calls):
    """One tool-call result event; each call is a (name, raw-arguments) pair."""
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": f"call_{index}", "name": name, "arguments": arguments}
                          for index, (name, arguments) in enumerate(calls)]}


class UsageProtocol:
    """Protocol double reporting scripted usage, then one plain result."""

    def __init__(self, *usage_values):
        self.calls = 0
        self.requests = []
        self._usage = list(usage_values)

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        usage_values = self._usage.pop(0) if self._usage else {"input": 1}
        yield {"type": "usage", "usage": usage_values,
               "finalFields": list(usage_values)}
        yield text_result("answer")


class ScriptProtocol:
    """Protocol double yielding a scripted sequence of full result events."""

    def __init__(self, results):
        self.calls = 0
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        yield dict(self._results.pop(0))


class Lane:
    """One conversation's scripted results, consumed in stream order.

    A step is either a result event or a callable building one from the
    dispatch it answers, so a later step can address a receipt committed by an
    earlier one.
    """

    def __init__(self, results):
        self.results = list(results)
        self.streams = 0

    def stream(self, request):
        self.streams += 1
        step = self.results.pop(0)
        return self._stream(step(request) if callable(step) else step)

    async def _stream(self, step):
        yield dict(step)


class RouterProtocol:
    """Protocol double routing each stream to a lane by its system prefix."""

    def __init__(self, lanes):
        self.lanes = lanes
        self.requests = []
        self.calls = 0

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        marker = request["payload"]["messages"][0]["content"]
        for key, lane in self.lanes.items():
            if key in marker:
                return lane.stream(request)
        raise AssertionError("unknown conversation lane: " + marker[:40])


def last_child_id(request) -> str:
    """The newest child id committed in the caller's own create receipts."""
    found = None
    for message in request["payload"]["messages"]:
        if message.get("role") != "tool":
            continue
        receipt = json.loads(message["content"])
        if "conversationId" in receipt:
            found = receipt["conversationId"]
    assert found is not None, "no create receipt in the caller history"
    return found


def requests_of(records) -> dict:
    """The committed frozen requests, keyed by the reference their key carries."""
    return {key[len(REQUEST_PREFIX):]: records[key]
            for key in sorted(records) if key.startswith(REQUEST_PREFIX)}


def attribution_of(record) -> tuple:
    """The origin, purpose and owner one committed request carries."""
    return record["origin"], record["purpose"], record["owner"]


def answer_usage(records, **scope):
    """One usage read over a committed snapshot."""
    return usage.usage_view(records, 1, **scope)


# ---------------------------------------------------------------- (real chain)

class SessionCase(unittest.IsolatedAsyncioTestCase):
    """One temporary volume and at most one assembled server per test."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-attribution-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _assemble(self, channel, protocol, **extra):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, **extra)
        return self.server

    def _create(self, server, name):
        return server.create_session(channel=name, session_id=str(uuid4()),
                                     principal=PRINCIPAL)


class GenerationAttributionTests(SessionCase):
    """A generation input records itself as the only sampling execution."""

    async def test_a_generation_request_freezes_both_axes_and_owner(self):
        self.server = make_server(self.data_dir,
                                  UsageProtocol({"input": 12, "output": 3}))
        session = self._create(self.server, "gen")
        submission = await session.submit(request_id="r1", content="hi")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        records = dict(session._journal.records)
        [request] = requests_of(records).values()
        # generation 输入没有 turn 也没有 conversation:owner 只记录业务输入
        self.assertEqual(attribution_of(request),
                         ("generation", "answer", {"submissionId": "r1"}))
        view = answer_usage(records)
        self.assertEqual(view["totals"]["tokens"]["total"], 15)
        self.assertEqual([(group["origin"], group["usage"]["attempts"])
                          for group in view["byOrigin"]],
                         [("generation", 1)])
        self.assertEqual([(group["purpose"], group["usage"]["attempts"])
                          for group in view["byPurpose"]],
                         [("answer", 1)])
        # 活动视图不再在归属关联处报 corrupt
        listing = activity.session_activity(records, 1)["requests"]
        self.assertEqual([(item["origin"], item["purpose"],
                           item["conversationId"]) for item in listing],
                         [("generation", "answer", None)])
        self.assertEqual(answer_usage(records, request_id="r1")
                         ["totals"]["attempts"], 1)


class InteractiveAttributionTests(SessionCase):
    """An interactive turn records its own turn and main conversation."""

    async def test_a_turn_request_names_its_turn_and_conversation(self):
        self.server = make_interactive_server(
            self.data_dir, UsageProtocol({"input": 10, "output": 1}))
        session = self._create(self.server, "chat")
        submission = await session.submit(request_id="r1", content="hi")
        await submission.wait()
        records = dict(session._journal.records)
        [request] = requests_of(records).values()
        turn_id = records["input:r1"]["turnId"]
        self.assertEqual(attribution_of(request),
                         ("interactive-turn", "answer",
                          {"submissionId": "r1", "turnId": turn_id,
                           "conversationKey": MAIN_KEY}))
        ref = next(iter(requests_of(records)))
        listing = activity.session_activity(records, 1)["requests"]
        self.assertEqual(listing, [{"requestRef": ref,
                                    "origin": "interactive-turn",
                                    "purpose": "answer",
                                    "status": "completed",
                                    "conversationId":
                                        records[MAIN_KEY]["conversationId"]}])

    async def test_an_input_scope_counts_only_the_requests_it_owns(self):
        self.server = make_interactive_server(
            self.data_dir, UsageProtocol({"input": 10, "output": 1},
                                         {"input": 20, "output": 2}))
        session = self._create(self.server, "chat")
        await (await session.submit(request_id="r1", content="one")).wait()
        await (await session.submit(request_id="r2", content="two")).wait()
        records = dict(session._journal.records)
        first = answer_usage(records, request_id="r1")
        second = answer_usage(records, request_id="r2")
        self.assertEqual((first["totals"]["attempts"],
                          first["totals"]["tokens"]["total"]), (1, 11))
        self.assertEqual((second["totals"]["attempts"],
                          second["totals"]["tokens"]["total"]), (1, 22))
        whole = answer_usage(records)
        self.assertEqual((whole["totals"]["attempts"],
                          whole["totals"]["tokens"]["total"]), (2, 33))


class WorkflowAttributionTests(SessionCase):
    """Workflow sampling records the investigation origin and its conversation."""

    async def test_a_workflow_phase_and_investigation_carry_attribution(self):
        async def advance(checkpoint, ctx):
            saved = checkpoint["saved"]
            if "1" not in saved:
                ctx.save({"probe": await ctx.request("probe", "probe", "hi")})
            elif "2" not in saved:
                found = await ctx.investigate("lookup", "probe", "find it")
                ctx.save({"found": found})
            else:
                ctx.finish({"answer": "ok"})

        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"probe": {"model": "prov/text",
                                                  "instructions": "Probe.",
                                                  "end": END_SCHEMA}}},
            initial=lambda content: {"task": content}, advance=advance)
        protocol = ScriptProtocol([text_result("sampled"),
                                   tool_result(("end", '{"answer": "found"}'))])
        self.server = self._assemble(channel, protocol)
        session = self._create(self.server, "flow")
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "completed")
        records = dict(session._journal.records)
        requests = requests_of(records)
        direct = next(record for record in requests.values()
                      if "conversationKey" not in record["owner"])
        investigation = next(record for record in requests.values()
                             if "conversationKey" in record["owner"])
        # 直接阶段没有 conversation/turn;调查轮次带上自己的 turn 与记录键
        self.assertEqual(attribution_of(direct),
                         ("investigation", "answer", {"submissionId": "r1"}))
        record_key = next(key for key in records
                          if key.startswith("conversation:investigation:"))
        conversation = records[record_key]
        self.assertEqual(attribution_of(investigation),
                         ("investigation", "answer",
                          {"submissionId": "r1",
                           "turnId": conversation["turnId"],
                           "conversationKey": record_key}))
        self.assertEqual(answer_usage(records, request_id="r1")
                         ["totals"]["attempts"], 2)
        scoped = answer_usage(records, request_id="r1",
                              investigation_ref=record_key)
        self.assertEqual((scoped["totals"]["attempts"],
                          [group["origin"] for group in scoped["byOrigin"]],
                          [group["purpose"] for group in scoped["byPurpose"]]),
                         (1, ["investigation"], ["answer"]))
        listing = activity.session_activity(records, 1)["requests"]
        self.assertEqual([item["origin"] for item in listing],
                         ["investigation", "investigation"])
        self.assertEqual([item["purpose"] for item in listing],
                         ["answer", "answer"])
        # 只有调查轮次关联到真实 conversation,直接阶段无 conversation
        self.assertEqual([item["conversationId"] for item in listing
                          if item["conversationId"] is not None],
                         [conversation["conversationId"]])
        unattached = sum(item["conversationId"] is None for item in listing)
        self.assertEqual(unattached, 1)


class LoopAttributionTests(SessionCase):
    """A loop round labels every sampling of the round as its own execution."""

    async def test_a_loop_round_carries_the_round_owner(self):
        async def advance(checkpoint, ctx):
            if "1" not in checkpoint["saved"]:
                ctx.save({"probe": await ctx.request("probe", "probe", "hi")})
            else:
                ctx.finish({"answer": "ok"})

        channel = define_loop_channel(
            name="tick", version="1", interval_ms=3600000,
            execute={"configurations": {"probe": {"model": "prov/text",
                                                  "instructions": "Probe."}}},
            initial=lambda content: {"task": content}, advance=advance)
        self.server = self._assemble(channel, ScriptProtocol([text_result("tick")]))
        session = self._create(self.server, "tick")
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "completed")
        records = dict(session._journal.records)
        [request] = requests_of(records).values()
        self.assertEqual(attribution_of(request),
                         ("loop-round", "answer", {"submissionId": "r1"}))
        self.assertEqual(answer_usage(records, request_id="r1")
                         ["totals"]["attempts"], 1)


class DelegationAttributionTests(SessionCase):
    """A child and its ask attribute the business input that created them."""

    async def test_a_child_and_an_ask_name_the_creating_input(self):
        parent = Lane([tool_result(("conversation_create",
                                    json.dumps({"key": "a", "target": "probe",
                                                "material": "find it"}))),
                       tool_result(("conversation_observe", '{"wait": true}')),
                       lambda request: tool_result(("conversation_message",
                                                    json.dumps({
                                                        "mode": "ask",
                                                        "conversationId":
                                                            last_child_id(request),
                                                        "content": "status?"}))),
                       text_result("done"), text_result("second")])
        child = Lane([tool_result(("end", '{"answer": "found"}')),
                      text_result("child says")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        self.server = self._assemble(channel, protocol)
        session = self._create(self.server, "chat")
        await (await session.submit(request_id="r1", content="go")).wait()
        await (await session.submit(request_id="r2", content="again")).wait()
        records = dict(session._journal.records)
        child_key = next(key for key in records
                         if key.startswith("conversation:child:"))
        child_conversation = records[child_key]
        requests = requests_of(records)
        turn_id = records["input:r1"]["turnId"]
        parent_round = ("interactive-turn", "answer",
                        {"submissionId": "r1", "turnId": turn_id,
                         "conversationKey": MAIN_KEY})
        # child 自身份发起的采样沿创建链归父业务输入 r1(执行类为 child-<kind>)
        self.assertEqual(
            [attribution_of(record) for record in requests.values()
             if record["origin"] != "interactive-turn"],
            [("child-interactive", "answer",
              {"submissionId": "r1", "turnId": child_conversation["turnId"],
               "conversationKey": child_key})])
        # 主 turn 的四轮主回答采样都归本输入与主 conversation
        rounds = [attribution_of(record) for record in requests.values()
                  if record["origin"] == "interactive-turn"
                  and record["purpose"] == "answer"
                  and record["owner"]["submissionId"] == "r1"]
        self.assertEqual(rounds, [parent_round] * len(rounds))
        self.assertEqual(len(rounds), 4)
        # ask 用目标模型与目标历史采样,但归属发送方输入与主 conversation;
        # 执行类仍是发送方轮的 interactive-turn,采样角色是独立轴的 ask
        ask = next(record for record in requests.values()
                   if any(message.get("content") == "status?"
                          for message in record["messages"]))
        self.assertEqual(attribution_of(ask),
                         ("interactive-turn", "ask", parent_round[2]))
        # 一个 turn 只归属一个 conversation:facts 的 turn 索引不被归属拆开
        by_turn = snapshot.turn_conversations(snapshot.requests(records))
        self.assertEqual(by_turn, {turn_id: MAIN_KEY,
                                   records["input:r2"]["turnId"]: MAIN_KEY,
                                   child_conversation["turnId"]: child_key})
        # 父输入范围包含其 child 与 ask 的采样,另一输入不含
        self.assertEqual(answer_usage(records, request_id="r1")
                         ["totals"]["attempts"], 6)
        self.assertEqual(answer_usage(records, request_id="r2")
                         ["totals"]["attempts"], 1)
        self.assertEqual(answer_usage(records)["totals"]["attempts"], 7)

    async def test_an_ask_keeps_its_own_sampling_role(self):
        """ask samples under the sender's origin yet its purpose is `ask`."""
        parent = Lane([lambda _request: tool_result(("conversation_create",
                                                    json.dumps({
                                                        "key": "a",
                                                        "target": "probe",
                                                        "material": "find it"}))),
                       tool_result(("conversation_observe", '{"wait": true}')),
                       lambda request: tool_result(("conversation_message",
                                                    json.dumps({
                                                        "mode": "ask",
                                                        "conversationId":
                                                            last_child_id(request),
                                                        "content": "status?"}))),
                       text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "found"}')),
                      text_result("child says")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        self.server = self._assemble(channel, protocol)
        session = self._create(self.server, "chat")
        await (await session.submit(request_id="r1", content="go")).wait()
        records = dict(session._journal.records)
        requests = requests_of(records)
        ask = next(record for record in requests.values()
                   if any(message.get("content") == "status?"
                          for message in record["messages"]))
        # conversation-delegation:120 —— ask 请求保留 purpose=ask,
        # 归发送方 conversation 及原外部 submission 计量
        self.assertEqual((ask["origin"], ask["purpose"]), ("interactive-turn", "ask"))
        self.assertEqual(ask["owner"],
                         {"submissionId": "r1",
                          "turnId": records["input:r1"]["turnId"],
                          "conversationKey": MAIN_KEY})
        # 按 purpose 分组时 ask 与主回答分开,按 origin 分组时同属发送方轮;
        # 两组各自合计 6 次 attempt(child 的 answer 属 child-interactive)
        view = answer_usage(records, request_id="r1")
        self.assertEqual([(group["purpose"], group["usage"]["attempts"])
                          for group in view["byPurpose"]],
                         [("answer", 5), ("ask", 1)])
        self.assertEqual([(group["origin"], group["usage"]["attempts"])
                          for group in view["byOrigin"]],
                         [("child-interactive", 1), ("interactive-turn", 5)])


# ------------------------------------------------------------- (replay damage)

def replays(owner: dict | None = None, origin: str | None = "generation",
            purpose: str | None = "answer") -> dict:
    """One committed snapshot; each attribution field is written when not None."""
    request = {"model": "a/m", "wireModel": "m", "maxOutputTokens": 8,
               "messages": [], "frozenAt": NOW}
    if origin is not None:
        request["origin"] = origin
    if purpose is not None:
        request["purpose"] = purpose
    if owner is not None:
        request["owner"] = owner
    return {"session": {"sessionId": "s1", "channel": "ch"},
            "input:r1": {"requestId": "r1", "content": "task",
                         "status": "completed", "acceptedAt": NOW},
            "request:req-1": request,
            "attempt:req-1:1": {"number": 1, "status": "succeeded",
                                "usage": {"input": 1},
                                "finalFields": ["input"]}}


class ReplayAttributionTests(unittest.TestCase):
    """A replayed request without attribution is damage, never an unknown."""

    def assert_corrupt(self, records, **scope) -> None:
        """A scoped usage read and the activity read refuse the snapshot."""
        for call in (lambda: usage.usage_view(records, 1, **scope),
                     lambda: activity.session_activity(records, 1)):
            with self.assertRaises(ServiceError) as caught:
                call()
            self.assertEqual((caught.exception.code, caught.exception.status),
                             ("corrupt-session", 503))

    def test_a_request_without_either_axis_is_damage(self):
        self.assertEqual(answer_usage(replays({"submissionId": "r1"}))
                         ["totals"]["attempts"], 1)
        for field in ("origin", "purpose"):
            with self.subTest(field=field):
                for value in (None, ""):
                    self.assert_corrupt(
                        replays({"submissionId": "r1"}, **{field: value}))

    def test_a_request_without_owner_is_damage(self):
        # 整次 session 读取不需要 owner;按范围/活动读取要解析归属,缺字段即损坏
        for owner in (None, {}, "r1", {"submissionId": ""},
                      {"submissionId": "r1", "turnId": 1},
                      {"submissionId": "r1", "conversationKey": 1}):
            with self.subTest(owner=owner):
                self.assert_corrupt(replays(owner), request_id="r1")


if __name__ == "__main__":
    unittest.main()
