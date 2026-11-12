"""Send wakes an observe(wait) caller: the message is the wait's third fact.

A send never advances its receiver: it only registers a pending inbox fact
at a next-step boundary. A caller suspended in ``conversation_observe(wait)``
must still wake for that fact, because the message is material the caller
needs at its next boundary — while the receipt stays a bounded activity
snapshot and the message itself is consumed exactly once by the next model
round. Only a message the receiver can currently deliver may do this: a
source set its current read refuses is not a wakeup, and the wait keeps its
original target condition.

Both facts belong to the waiting conversation's own turn: a child resumed
after a restart reads the messages bound to its turn, never those of the
parent turn the external input record names.

These tests drive the real entries — the channel's coordination tools, the
registered ``session._waiters`` wakeups, ``message.consume`` at a batch
boundary and the turn's own completion — and read the durable journal back.
Protocol doubles and scripted lanes come from ``test_delegation``; the
source authority, the source-carrying tool and ``send_to_parent`` come from
``test_send_material_sources``.
"""

import asyncio
import json
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel
from solaris_agent.core.conversation.delegation import state, wait_graph

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, Lane, PARENT_MARKER, RouterProtocol,
                              _last_created_id, create_call, message_call,
                              text_result, tool_result)
from .test_send_material_sources import (Authority, query_call, query_tool,
                                         send_to_parent)

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
# 每个 child 需要各自的指令前缀,RouterProtocol 才能按真实对话分流脚本。
AUDIT_MARKER = "Audit the second path."
DEEP_MARKER = "Dig deeper."
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA},
                          "audit": {"model": "prov/text",
                                    "instructions": AUDIT_MARKER,
                                    "end": END_SCHEMA},
                          "deep": {"model": "prov/text",
                                   "instructions": DEEP_MARKER,
                                   "end": END_SCHEMA}}}
END = tool_result(("end", '{"answer": "ok"}'))
INTERNAL = "Internal message from conversation"


def create_pair():
    """One parallel batch creating A (probe) and B (audit).

    Receipts keep call order, so ``_last_created_id`` yields B's id — the
    target the observing caller waits on while A sends to it.
    """
    return tool_result(
        ("conversation_create",
         json.dumps({"key": "a", "target": "probe", "material": "probe"})),
        ("conversation_create",
         json.dumps({"key": "b", "target": "audit", "material": "audit"})))


def observe_last(wait=True):
    """A scripted observe call on the newest created child (B)."""
    def build(request):
        return tool_result(("conversation_observe",
                            json.dumps({
                                "conversationIds": [_last_created_id(request)],
                                "wait": wait})))
    return build


def observe_children(wait):
    """A scripted observe call on every direct child of the caller's turn."""
    return tool_result(("conversation_observe", json.dumps({"wait": wait})))


def send_to_parent_after(authority, content, *revoked):
    """Send to the caller's parent after revoking read of these sources.

    The revocation lands while the child's own frozen request is already
    dispatched, so it refuses the receiver's read at admission instead of
    the sender's dispatch.
    """
    def build(request):
        authority.deny(*revoked)
        return send_to_parent(content)(request)
    return build


@contextmanager
def revoke_on_wake(authority, source):
    """Revoke one source at the very wakeup a send would deliver.

    The send's batch — inbox fact and accepted receipt — has committed, so
    only the notification itself is still ahead. Denying inside that window
    is the "admitted, not yet woken" position; the controller still forwards
    the wakeup, and the waiter must judge the fact as undeliverable.
    """
    original = wait_graph.notify

    def notify_then_revoke(session):
        if any(item["delivery"] == "pending"
               for item in session._inbox.values()):
            authority.deny(source)
        original(session)

    with mock.patch.object(wait_graph, "notify", side_effect=notify_then_revoke):
        yield


class ObserveMessageWakeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-observe-wake-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.authority = Authority()

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, session_id=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION,
            tools=["query"])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authority,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[query_tool()])
        return self.server.create_session(channel="chat",
                                          session_id=session_id or str(uuid4()),
                                          principal=PRINCIPAL)

    def _journal(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text(encoding="utf-8")
                .splitlines()]

    def _records(self, session, prefix):
        latest = {}
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    def _observed(self, session):
        """The newest committed observe receipt, or None before one exists."""
        for entry in reversed(session.messages(limit=200)["messages"]):
            if entry.get("role") == "tool" \
                    and entry.get("name") == "conversation_observe":
                return json.loads(entry["content"])
        return None

    def _call_error(self, session, name):
        """The first persisted error of one coordination call, if any."""
        for record in self._records(session, "call:").values():
            if record.get("name") == name and record.get("error"):
                return record["error"]
        return None

    @staticmethod
    def _child(session, key):
        """The child conversation created with one stable delegation key."""
        for carrier in session._children.values():
            if carrier.conversation.get("delegationKey") == key:
                return carrier
        raise AssertionError("no child conversation with key " + key)

    @staticmethod
    def _pending(session):
        return [item for item in session._inbox.values()
                if item["delivery"] == "pending"]

    @staticmethod
    def _suspended(session):
        """The admitted observe(wait) ToolCalls a restart would rebuild."""
        return [record for record in session._calls.values()
                if record.get("name") == "conversation_observe"
                and record.get("status") == "running"
                and (record.get("prepared") or {}).get("wait") is True]

    @staticmethod
    def _observe_of(carrier):
        """The newest committed observe receipt of one conversation."""
        for entry in reversed(carrier._history()):
            if entry.get("role") == "tool" \
                    and entry.get("name") == "conversation_observe":
                return json.loads(entry["content"])
        return None

    @staticmethod
    def _parent_requests(protocol):
        return [request for request in protocol.requests
                if PARENT_MARKER in request["payload"]["messages"][0]["content"]]

    @staticmethod
    def _internal(history):
        return [entry for entry in history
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

    async def test_a_send_wakes_the_wait_before_the_target_ends(self):
        send_gate = asyncio.Event()
        park_gate = asyncio.Event()
        target_gate = asyncio.Event()
        parent = Lane([create_pair(), observe_last(), text_result("done")])
        # 发送方发送后停在采样中:这条观察没有第二个可用的通知来源
        sender = Lane([(send_gate, send_to_parent("keep going")),
                       (park_gate, END)])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: target})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        # 观察者已登记唤醒;发送方此刻才接纳消息,唤醒只能来自这条事实
        await self._eventually(lambda: session._waiters)
        self.assertIsNone(self._observed(session))
        send_gate.set()
        await self._eventually(lambda: self._observed(session) is not None)
        observed = self._observed(session)
        self.assertEqual(observed["reason"], "message")
        self.assertEqual(observed["items"][0]["status"], "working")
        # 目标仍未终结:返回的是消息,不是终态;wait-any 的真实摘要不变
        target_id = observed["items"][0]["conversationId"]
        status = next(record["status"] for record in
                      self._records(session, "conversation:child:").values()
                      if record["conversationId"] == target_id)
        self.assertEqual(status, "working")
        # 消息在下一边界被消费一次:历史一条、inbox consumed、请求只带一次
        await self._eventually(lambda: self._internal(session._history()))
        self.assertEqual(len(self._internal(session._history())), 1)
        self.assertEqual([item["delivery"] for item in
                          self._records(session, "inbox:").values()],
                         ["consumed"])
        carried = [request for request in self._parent_requests(protocol)
                   if "keep going" in json.dumps(request["payload"])]
        self.assertEqual(len(carried), 1)
        park_gate.set()
        target_gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})

    async def test_a_revoked_source_before_the_wake_keeps_the_wait(self):
        send_gate = asyncio.Event()
        target_gate = asyncio.Event()
        parent = Lane([create_pair(), observe_last(), text_result("done")])
        sender = Lane([query_call(),
                       (send_gate, send_to_parent("relay me")), END])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: target})
        session = self._create(protocol)
        with revoke_on_wake(self.authority, "doc:a"):
            submission = await session.submit(request_id="r1", content="go")
            await self._eventually(lambda: session._waiters)
            registered = session._waiters[0]
            send_gate.set()
            await self._eventually(lambda: self._records(session, "inbox:"))
            self.assertIn("doc:a", self.authority.denied)
            # 唤醒送达后观察者复查并重新登记;新事件对象证明这一轮复查已完成,
            # 而撤权已成立,所以它不能以 message 完成
            await self._eventually(
                lambda: session._waiters and session._waiters[0] is not registered)
            self.assertIsNone(self._observed(session))
            self.assertEqual([item["delivery"] for item in
                              self._records(session, "inbox:").values()],
                             ["pending"])
            # 不可投递不是终态:继续等到目标终结,以 completed 完成原等待
            target_gate.set()
            # 观察已经以 completed 返回;接收方自己的完成门按拒绝失败收尾
            self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                             {"status": "failed",
                              "code": "conversation-forbidden"})
        observed = self._observed(session)
        self.assertEqual(observed["reason"], "completed")
        self.assertEqual(observed["items"][0]["status"], "completed")
        # 拒绝的消息明确未处理:不进入历史,也不留在 pending 里
        self.assertEqual([item["delivery"] for item in
                          self._records(session, "inbox:").values()],
                         ["discarded"])
        self.assertFalse(self._internal(session._history()))

    async def test_a_cold_reopen_delivers_the_pending_message_first(self):
        send_gate = asyncio.Event()
        target_gate = asyncio.Event()
        session_id = str(uuid4())
        parent = Lane([create_pair(), observe_last()])
        # A 发送后停在采样中:重启时按 result-unknown 收束,崩溃点只留下
        # "已接纳、未消费"的消息与仍挂起的观察者
        sender = Lane([(send_gate, send_to_parent("hold this")),
                       (asyncio.Event(), END)])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: target})
        # 崩溃点:接纳已提交,唤醒从未送达观察者
        with mock.patch.object(wait_graph, "notify", return_value=None):
            session = self._create(protocol, session_id=session_id)
            await session.submit(request_id="r1", content="go")
            await self._eventually(lambda: session._waiters)
            send_gate.set()
            await self._eventually(lambda: self._records(session, "inbox:"))
            self.assertIsNone(self._observed(session))
            await self.server.close()
        self.server = None
        reopened = self._create(
            RouterProtocol({PARENT_MARKER: Lane([text_result("resumed")]),
                            CHILD_MARKER: Lane([END]),
                            AUDIT_MARKER: Lane([END])}),
            session_id=session_id)
        self.assertTrue(reopened.recover())
        replayed = await reopened.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 5),
                         {"status": "completed", "output": "resumed"})
        # 恢复先看可投递消息:目标已在重启时收束,原等待仍以 message 完成,
        # 不重新挂起
        observed = self._observed(reopened)
        self.assertEqual(observed["reason"], "message")
        self.assertEqual(observed["items"][0]["status"], "failed")
        self.assertEqual([item["delivery"] for item in
                          self._records(reopened, "inbox:").values()],
                         ["consumed"])
        self.assertEqual(len(self._internal(reopened._history())), 1)

    async def test_an_undeliverable_pending_does_not_return_at_the_entry(self):
        send_gate = asyncio.Event()
        observe_gate = asyncio.Event()
        target_gate = asyncio.Event()
        parent = Lane([create_pair(), (observe_gate, observe_last()),
                       text_result("done")])
        sender = Lane([query_call(),
                       (send_gate, send_to_parent("relay me")), END])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: target})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        # 观察调用还在派发中,消息先被接纳,随后撤权
        await self._eventually(lambda: parent.streams == 2)
        send_gate.set()
        await self._eventually(lambda: self._records(session, "inbox:"))
        self.authority.deny("doc:a")
        observe_gate.set()
        # 入口即时返回只认可投递消息:不可投递的 pending 不得直接返回 message
        await self._eventually(lambda: session._waiters)
        self.assertIsNone(self._observed(session))
        target_gate.set()
        # 目标终结让观察以 completed 返回;接收方的完成门按拒绝失败收尾
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "failed", "code": "conversation-forbidden"})
        self.assertEqual(self._observed(session)["reason"], "completed")
        self.assertEqual([item["delivery"] for item in
                          self._records(session, "inbox:").values()],
                         ["discarded"])
        self.assertFalse(self._internal(session._history()))

    async def test_without_a_message_the_target_terminal_still_completes(self):
        target_gate = asyncio.Event()
        parent = Lane([create_pair(), observe_last(), text_result("done")])
        sender = Lane([END])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: target})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: session._waiters)
        self.assertIsNone(self._observed(session))
        target_gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})
        observed = self._observed(session)
        self.assertEqual(observed["reason"], "completed")
        self.assertEqual(observed["items"][0]["status"], "completed")
        self.assertEqual(self._records(session, "inbox:"), {})
        self.assertFalse(self._internal(session._history()))

    async def test_a_rejected_send_wakes_nobody_and_writes_no_entry(self):
        target_gate = asyncio.Event()
        parent = Lane([create_pair(), observe_last(), text_result("done")])
        sender = Lane([query_call(),
                       send_to_parent_after(self.authority, "relay me", "doc:a"),
                       END])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: target})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: session._waiters)
        await self._eventually(
            lambda: self._call_error(session, "conversation_message"))
        refused = self._call_error(session, "conversation_message")
        # 接收方当前无 read:拒绝沿原回执落地,零收件事实,观察者不醒来
        self.assertEqual(refused["code"], "conversation-forbidden")
        self.assertEqual(refused["details"]["constraint"], "material-read")
        self.assertEqual(self._records(session, "inbox:"), {})
        self.assertIsNone(self._observed(session))
        target_gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})
        self.assertEqual(self._observed(session)["reason"], "completed")
        self.assertFalse(self._internal(session._history()))

    async def test_a_resumed_child_wait_reads_its_own_turn_only(self):
        send_gate = asyncio.Event()
        relay_gate = asyncio.Event()
        park_gate = asyncio.Event()
        target_gate = asyncio.Event()
        session_id = str(uuid4())
        parent = Lane([create_pair(),
                       (send_gate, message_call("send", "focus b")),
                       observe_last()])
        # A 转达父级后停在采样中:重启只收束它,崩溃点保留它的 turn
        sender = Lane([(relay_gate, send_to_parent("from a")),
                       (park_gate, END)])
        # B 先等自己的孙级,再收到父级的消息
        child = Lane([create_call("g", target="deep"), observe_last(), END])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: child,
                                   DEEP_MARKER: target})
        # 崩溃点:两条 send 都已接纳,唤醒从未送达任何一个观察者
        with mock.patch.object(wait_graph, "notify", return_value=None):
            session = self._create(protocol, session_id=session_id)
            await session.submit(request_id="r1", content="go")
            await self._eventually(
                lambda: any(c.conversation.get("delegationKey") == "b"
                            and state.suspended_wait(session, c, c.turn_id)
                            is not None
                            for c in session._children.values()))
            send_gate.set()
            await self._eventually(lambda: len(self._pending(session)) == 1
                                   and len(self._suspended(session)) == 2)
            relay_gate.set()
            await self._eventually(lambda: len(self._pending(session)) == 2)
            await self.server.close()
        self.server = None
        reopened = self._create(
            RouterProtocol({PARENT_MARKER: Lane([text_result("parent done")]),
                            CHILD_MARKER: Lane([END]),
                            AUDIT_MARKER: Lane([END]),
                            DEEP_MARKER: Lane([END])}),
            session_id=session_id)
        self.assertTrue(reopened.recover())
        carrier = self._child(reopened, "b")
        await self._eventually(lambda: self._observe_of(carrier) is not None)
        observed = self._observe_of(carrier)
        # 子级等待只认自己 turn 的消息:目标已随重启收束,消息仍排在终态前
        self.assertEqual(observed["reason"], "message")
        self.assertEqual(observed["items"][0]["status"], "failed")
        # 各自 turn 消费各自己的消息:子级拿到父级的 send,父级拿到 A 的转达
        await self._eventually(lambda: self._internal(carrier._history()))
        mine = self._internal(carrier._history())
        self.assertEqual(len(mine), 1)
        self.assertIn("focus b", mine[0]["content"])
        self.assertEqual(self._observed(reopened)["reason"], "message")
        theirs = self._internal(reopened._history())
        self.assertEqual(len(theirs), 1)
        self.assertIn("from a", theirs[0]["content"])
        target_gate.set()
        replayed = await reopened.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 5),
                         {"status": "completed", "output": "parent done"})

    async def test_a_resumed_child_wait_ignores_a_parent_turn_message(self):
        relay_gate = asyncio.Event()
        park_gate = asyncio.Event()
        target_gate = asyncio.Event()
        session_id = str(uuid4())
        parent = Lane([create_pair(), observe_last()])
        sender = Lane([(relay_gate, send_to_parent("from a")),
                       (park_gate, END)])
        child = Lane([create_call("g", target="deep"), observe_last(), END])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: child,
                                   DEEP_MARKER: target})
        # 崩溃点:只有父 turn 收到消息,子级等待没有任何可投递事实
        with mock.patch.object(wait_graph, "notify", return_value=None):
            session = self._create(protocol, session_id=session_id)
            await session.submit(request_id="r1", content="go")
            await self._eventually(lambda: len(self._suspended(session)) == 2)
            relay_gate.set()
            await self._eventually(lambda: len(self._pending(session)) == 1)
            await self.server.close()
        self.server = None
        reopened = self._create(
            RouterProtocol({PARENT_MARKER: Lane([text_result("parent done")]),
                            CHILD_MARKER: Lane([END]),
                            AUDIT_MARKER: Lane([END]),
                            DEEP_MARKER: Lane([END])}),
            session_id=session_id)
        self.assertTrue(reopened.recover())
        carrier = self._child(reopened, "b")
        await self._eventually(lambda: self._observe_of(carrier) is not None)
        observed = self._observe_of(carrier)
        # 父 turn 的消息不属于子级:子级等待仍按目标终态完成
        self.assertEqual(observed["reason"], "completed")
        self.assertEqual(observed["items"][0]["status"], "failed")
        self.assertFalse(self._internal(carrier._history()))
        # 那条消息由父级自己的边界消费,子级不借它完成自己的等待
        self.assertEqual(self._observed(reopened)["reason"], "message")
        await self._eventually(lambda: self._internal(reopened._history()))
        self.assertIn("from a", self._internal(reopened._history())[0]["content"])
        self.assertEqual([item["delivery"] for item in
                          self._records(reopened, "inbox:").values()],
                         ["consumed"])
        target_gate.set()
        replayed = await reopened.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 5),
                         {"status": "completed", "output": "parent done"})

    async def test_wait_false_keeps_returning_the_snapshot(self):
        send_gate = asyncio.Event()
        target_gate = asyncio.Event()
        parent = Lane([create_pair(), observe_children(wait=False),
                       text_result("done")])
        sender = Lane([(send_gate, END)])
        target = Lane([(target_gate, END)])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: sender,
                                   AUDIT_MARKER: target})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        # 两个目标都还在工作,wait:false 仍立即给快照,不进入等待
        await self._eventually(lambda: self._observed(session) is not None)
        observed = self._observed(session)
        self.assertEqual(observed["reason"], "snapshot")
        self.assertEqual(sorted(item["status"] for item in observed["items"]),
                         ["working", "working"])
        send_gate.set()
        target_gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})


if __name__ == "__main__":
    unittest.main()
