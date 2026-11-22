"""完成门的来源授权三态与回调后复核。

一条已接纳的 send 在接收方收束时按接纳时冻结的来源集合复查接收方当前
``read``,三种回答各有自己的去向:

- 明确拒绝(``False``)→ 该消息不消费,接收方输入走既有失败路径
  ``conversation-forbidden``;消息明确未处理,不以成功终态丢弃。
- 不可确认(``None``)→ 不消费;输入落既有 blocked 检查点
  ``authorization-unavailable``,消息保持 pending,获准恢复后再消费。
- 允许(``True``)→ 现有 defer:继续推迟完成,由下一轮消费。

来源检查会重入宿主,所以停止、关闭、期限与竞争终态在回调之后重新读一次;
回调期间保存的停止/期限与回调后新接纳的消息都不被旧候选越过。child 没有
自己的 blocked 状态,所以不可确认既不终结它也不丢弃消息:end 回执照常配对,
消息保持 pending,检查点落在创建该 child 的输入上,获准恢复后同一 child
conversation/turn 重新驱动并在下一边界消费一次后正常完成。调查同样落父输入的
blocked 检查点。

真实入口:channel 的 ``conversation_message`` 工具、``message`` 消费/完成门与
session 的终态提交;断言读回已提交的 journal 事实。
"""

import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_workflow_channel)
from solaris_agent.core.conversation.delegation import child as delegation_child
from solaris_agent.core.conversation.delegation import message
from solaris_agent.session import steer
from solaris_agent.session import stop as stop_session
from solaris_agent.util import time as time_util

from .fakes import PROVIDER, PRINCIPAL
from .test_delegation import (CHILD_MARKER, Lane, RouterProtocol, create_call,
                              text_result, tool_result)
from .test_send_material_sources import (Authority, query_call, query_tool,
                                         send_to_parent)

END = tool_result(("end", '{"answer": "ok"}'))
MAIN_DONE = text_result("ok")
INTERNAL = "Internal message from conversation"
PARENT_MARKER = "Chat briefly."
DEEP_MARKER = "Deep child path."
INVESTIGATION_MARKER = "Investigate one path."
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA},
                          "deep": {"model": "prov/text",
                                   "instructions": DEEP_MARKER,
                                   "end": END_SCHEMA}}}
START = "2026-01-01T10:00:00+00:00"


class FakeClock:
    """Settable wall clock; a test advances it inside one host callback."""

    def __init__(self):
        self.current = datetime.fromisoformat(START)

    def now(self):
        return self.current

    def advance(self, milliseconds):
        self.current += timedelta(milliseconds=milliseconds)


def create_deep(key):
    """A scripted create of one grandchild under the ``deep`` target."""
    return tool_result(("conversation_create",
                        json.dumps({"key": key, "target": "deep",
                                    "material": "dig"})))


class CompletionMaterialAuthTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-completion-auth-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.authority = Authority()
        self.previous_clock = time_util.clock()
        self.clock = FakeClock()
        time_util.use_clock(self.clock)

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        time_util.use_clock(self.previous_clock)
        self._temp.cleanup()

    def _create(self, protocol, *, limits=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION,
            tools=["query"], limits=limits)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authority,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[query_tool()])
        return self.server.create_session(channel="chat",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _workflow(self, advance, protocol):
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": INVESTIGATION_MARKER,
                "tools": ["query"], "end": END_SCHEMA}}},
            delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authority,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[query_tool()])
        return self.server.create_session(channel="flow",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _journal(self, session):
        path = self.data_dir / session.channel.name / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text(encoding="utf-8")
                .splitlines()]

    def _records(self, session, prefix):
        latest = {}
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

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
    async def _eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    @staticmethod
    def _carrier(session):
        children = list(session._children.values())
        if not children:
            raise AssertionError("no child conversation yet")
        return children[0]

    async def _receiver_with_a_message(self, *, limits=None):
        """A parent that accepts one send from its child, then completes."""
        gate = asyncio.Event()
        parent = Lane([create_call("a"), (gate, MAIN_DONE), *([MAIN_DONE] * 6)])
        child = Lane([query_call(), send_to_parent("relay me"), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}),
                               limits=limits)
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        return session, submission, gate

    async def test_a_revoked_read_fails_the_receiving_input(self):
        session, submission, gate = await self._receiver_with_a_message()
        # 接纳后撤权:成功候选放弃,消息明确未处理,历史零内部消息
        self.authority.deny("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "failed", "code": "conversation-forbidden"})
        self.assertEqual(self._deliveries(session), ["discarded"])
        self.assertEqual(self._internal(session), [])
        # 发送方不受影响:它自己的终态仍然是 completed
        self.assertEqual([record["status"] for record in
                          self._records(session, "conversation:child:").values()],
                         ["completed"])

    async def test_an_unconfirmed_read_blocks_with_the_message_still_pending(self):
        session, submission, gate = await self._receiver_with_a_message()
        self.authority.lose("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        # 不可确认不是拒绝:消息仍 pending,恢复位置保留
        self.assertEqual(self._deliveries(session), ["pending"])
        self.assertEqual(self._internal(session), [])
        self.authority.unavailable.clear()
        self.assertTrue(session.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": "ok"})
        # 获准恢复后在下一边界消费一次并进入历史
        self.assertEqual(self._deliveries(session), ["consumed"])
        self.assertEqual(len(self._internal(session)), 1)

    async def test_a_stop_saved_in_the_gate_callback_wins(self):
        session, submission, gate = await self._receiver_with_a_message()
        record = session._inputs["r1"]
        original = message.completion_pending
        during = {}

        def gate_then_stop(session_, carrier_, turn_id):
            found = original(session_, carrier_, turn_id)
            if carrier_ is not session_:
                return found
            stopped = stop_session._commit_stop(session_, record,
                                                "current-turn", "discard")
            steer.publish(session_, stopped)
            # 回调返回前停止已经落盘,后续成功提交不得覆盖它。
            during["stop"] = session_._stop.get("requestId")
            during["turn"] = session_._turns[record["turnId"]]["status"]
            return found

        with mock.patch.object(message, "completion_pending",
                               side_effect=gate_then_stop):
            gate.set()
            result = await asyncio.wait_for(submission.wait(), 3)
        # 停止决定先于成功提交存在。可读消息在进门前已经消费并写入历史,
        # 后续停止不回滚这条已持久事实。
        self.assertEqual(
            (during.get("stop"), during.get("turn"), result,
             session._turns[record["turnId"]]["status"],
             self._deliveries(session), len(self._internal(session))),
            ("r1", "cancelled", {"status": "cancelled"}, "cancelled",
             ["consumed"], 1))

    async def test_a_deadline_reached_in_the_gate_callback_wins(self):
        session, submission, gate = await self._receiver_with_a_message(
            limits={"timeoutMs": 1000})
        original = message.completion_pending
        during = {}

        def gate_then_expire(session_, carrier_, turn_id):
            found = original(session_, carrier_, turn_id)
            if carrier_ is not session_:
                return found
            self.clock.advance(2000)
            deadline = session_._inputs["r1"].get("deadlineAt")
            during["expired"] = time_util.expired(deadline)
            during["deadline"] = deadline
            return found

        with mock.patch.object(message, "completion_pending",
                               side_effect=gate_then_expire):
            gate.set()
            result = await asyncio.wait_for(submission.wait(), 3)
        # 同一完成窗口里期限已经越过,成功提交不得落地。可读消息同样
        # 在进门前已经消费,期限失败不回滚这条已持久历史。
        self.assertEqual(
            (during.get("expired"), during.get("deadline"), result,
             self._deliveries(session), len(self._internal(session))),
            (True, session._inputs["r1"].get("deadlineAt"),
             {"status": "failed", "code": "deadline"}, ["consumed"], 1))

    async def test_a_message_accepted_in_the_gate_callback_is_not_bypassed(self):
        gate = asyncio.Event()
        # 普通文本完成不带 end 回执:第一次来源检查就是 close_turn 的完成门
        parent = Lane([create_call("a"), (gate, text_result("done")),
                       text_result("done")])
        child = Lane([query_call(), send_to_parent("relay me"), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        # M1 被拒,门会真的问宿主;获准的新消息在同一回调窗口被接纳
        self.authority.deny("doc:a")
        original = message.completion_pending
        injected = []

        def gate_then_accept(session_, carrier_, turn_id):
            found = original(session_, carrier_, turn_id)
            if not injected:
                injected.append(found)
                session_._inbox["late-message"] = {
                    "messageId": "late-message",
                    "senderConversationId": "sender",
                    "targetKey": session_.conversation["key"],
                    "targetTurn": turn_id, "content": "late material",
                    "delivery": "pending", "sources": []}
            return found

        with mock.patch.object(message, "completion_pending",
                               side_effect=gate_then_accept):
            gate.set()
            self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                             {"status": "failed",
                              "code": "conversation-forbidden"})
        # 旧候选没有越过它:新消息在下一边界被消费,而不是被失败批丢弃
        self.assertEqual(session._inbox["late-message"]["delivery"], "consumed")
        self.assertEqual(len(self._internal(session)), 1)

    async def test_a_readable_message_still_defers_the_completion(self):
        gate = asyncio.Event()
        parent = Lane([create_call("a"), (gate, MAIN_DONE), MAIN_DONE])
        child = Lane([query_call(), send_to_parent("focus"), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        self.assertEqual(self._deliveries(session), ["pending"])
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": "ok"})
        # 可投递的消息仍推迟完成:进入历史恰好一次后才收尾
        self.assertEqual(self._deliveries(session), ["consumed"])
        internal = self._internal(session)
        self.assertEqual(len(internal), 1)
        self.assertEqual(internal[0]["sources"], ["doc:a"])

    async def _child_with_a_message(self):
        """A child of the main turn that receives one send from its own child."""
        gate = asyncio.Event()
        parent = Lane([create_call("a"),
                       tool_result(("conversation_observe", '{"wait": true}')),
                       text_result("done")])
        child = Lane([create_deep("g"), (gate, END), END])
        grandchild = Lane([query_call(), send_to_parent("relay me"), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child,
                                               DEEP_MARKER: grandchild}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        return session, submission, gate

    async def test_a_child_refusal_fails_the_child_conversation(self):
        session, submission, gate = await self._child_with_a_message()
        self.authority.deny("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": "done"})
        # child 的完成门同形:拒绝 → 局部 failed,消息明确未处理
        records = self._records(session, "conversation:child:")
        receiver = self._carrier(session)
        self.assertEqual((records[receiver.key]["status"],
                          records[receiver.key]["code"]),
                         ("failed", "conversation-forbidden"))
        self.assertEqual(self._deliveries(session), ["discarded"])
        self.assertEqual(self._internal(receiver), [])

    async def test_a_child_unconfirmed_read_blocks_the_owning_input(self):
        session, submission, gate = await self._child_with_a_message()
        self.authority.lose("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        # child 没有自己的 blocked 状态:检查点落在创建它的输入上,
        # child 保持 working,消息与恢复位置都保留,不谎报完成也不丢弃。
        records = self._records(session, "conversation:child:")
        receiver = self._carrier(session)
        self.assertEqual(records[receiver.key]["status"], "working")
        self.assertEqual(self._deliveries(session), ["pending"])
        self.assertEqual(self._internal(receiver), [])
        # 获准恢复:同一 child conversation/turn 重新驱动,边界消费恰一次。
        self.authority.unavailable.clear()
        self.assertTrue(session.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": "done"})
        records = self._records(session, "conversation:child:")
        self.assertEqual(records[receiver.key]["status"], "completed")
        self.assertEqual(records[receiver.key]["candidate"], {"answer": "ok"})
        self.assertEqual(self._deliveries(session), ["consumed"])
        internal = self._internal(receiver)
        self.assertEqual(len(internal), 1)
        self.assertEqual(internal[0]["sources"], ["doc:a"])

    async def test_a_child_stop_saved_in_the_gate_callback_wins(self):
        session, submission, gate = await self._child_with_a_message()
        receiver = self._carrier(session)
        # 拒绝让消息停到完成门(否则消费会先把它拿走),再在门里撤销 child
        self.authority.deny("doc:a")
        original = message.completion_pending

        def gate_then_cancel(session_, carrier_, turn_id):
            found = original(session_, carrier_, turn_id)
            if carrier_.conversation["key"] == receiver.key:
                delegation_child.close_subtree(session_, carrier_,
                                               "cancelled", "cancelled")
            return found

        with mock.patch.object(message, "completion_pending",
                               side_effect=gate_then_cancel):
            gate.set()
            self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                             {"status": "completed", "output": "done"})
        # 取消先赢:迟到的 completed 候选不重写 child 终态,也不发布候选
        record = self._records(session, "conversation:child:")[receiver.key]
        self.assertEqual(record["status"], "cancelled")
        self.assertNotIn("candidate", record)
        self.assertEqual(self._deliveries(session), ["discarded"])

    async def test_an_investigation_stop_saved_in_the_gate_callback_wins(self):
        session, submission, gate = await self._investigation_with_a_message()
        record = session._inputs["r1"]
        # 拒绝让消息停到完成门(否则消费会先把它拿走),再在门里保存停止
        self.authority.deny("doc:a")
        original = message.completion_pending

        def gate_then_stop(session_, carrier_, turn_id):
            found = original(session_, carrier_, turn_id)
            stopped = stop_session._commit_stop(session_, record,
                                                "current-turn", "discard")
            submission._finish(session_._result_view(stopped))
            return found

        with mock.patch.object(message, "completion_pending",
                               side_effect=gate_then_stop):
            gate.set()
            self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                             {"status": "cancelled"})
        # 停止批已闭合调查条目(既有形状:failed + code cancelled):
        # 迟到的 end 不把它改写成 completed
        entry = session._workflow["investigations"]["K1"]
        self.assertEqual((entry["status"], entry["code"]),
                         ("failed", "cancelled"))
        self.assertEqual(self._internal(self._investigation(session)), [])

    async def test_an_investigation_refusal_fails_the_workflow_input(self):
        session, submission, gate = await self._investigation_with_a_message()
        self.authority.deny("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "failed", "code": "conversation-forbidden"})
        self.assertEqual(self._deliveries(session), ["discarded"])
        entry = session._workflow["investigations"]["K1"]
        self.assertEqual((entry["status"], entry["code"]),
                         ("failed", "conversation-forbidden"))
        self.assertEqual(self._internal(self._investigation(session)), [])

    async def test_an_investigation_unconfirmed_read_blocks_the_input(self):
        session, submission, gate = await self._investigation_with_a_message()
        self.authority.lose("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        # 调查保持 active,消息仍 pending:这是一个可恢复检查点
        entry = session._workflow["investigations"]["K1"]
        self.assertEqual(entry["status"], "active")
        self.assertEqual(self._deliveries(session), ["pending"])
        self.assertTrue(await submission._join(3))
        self.authority.unavailable.clear()
        self.assertTrue(session.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": {"answer": "ok"}})
        self.assertEqual(self._deliveries(session), ["consumed"])
        self.assertEqual(len(self._internal(self._investigation(session))), 1)

    async def _investigation_with_a_message(self):
        """One investigation whose child sends it material before its end."""
        gate = asyncio.Event()
        investigation = Lane([create_deep("g"), (gate, END), END])
        child = Lane([query_call(), send_to_parent("relay me"), END])

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "material"))

        protocol = RouterProtocol({INVESTIGATION_MARKER: investigation,
                                   DEEP_MARKER: child})
        session = self._workflow(advance, protocol)
        submission = await session.submit(request_id="r1", content="{}")
        await self._eventually(lambda: self._records(session, "inbox:"))
        return session, submission, gate

    @staticmethod
    def _investigation(session):
        return session._investigations["conversation:investigation:K1"]


if __name__ == "__main__":
    unittest.main()
