"""冷恢复:blocked 检查点背后的 parked child 与已终结 child。

child 完成门的来源复查不可确认时,消息保持 pending、child 保持 working、
所在输入落到 blocked 检查点,child 自己的驱动随之结束。同进程里输入的驱动
仍挂在那次等待上,所以 `recover()` 只重开位置并经
`delegation_child.resume_parked` 重新驱动 child。进程被杀后没有任何活驱动:
只重开位置并启动输入驱动会重新挂起同一次等待,而 child 那边再也没有人消费
消息、推进轮次,submission 只能等到期限。

这些用例把派发中的整份日志连同 `.artifacts` 正文冻结成一份副本,再在副本上
另开一个 server,正是被杀的进程留下的形状。覆盖:

- 冷开 `recover()` 重建该输入下没有活驱动的 working child:消息在下一边界
  消费恰一次进入 child 历史、child 以自己的 end 候选完成,父 submission 在
  期限内完成;重复 `recover()` 不再起第二条驱动、不再消费一次。
- 已按明确拒绝收束的 child(`failed`/`conversation-forbidden`)不被冷恢复
  重驱:它不取得驱动、不产生新模型请求,原终态与已丢弃的消息都不变。
"""

import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool)

from .fakes import PROVIDER, PRINCIPAL
from .test_completion_material_auth import create_deep
from .test_delegation import (Lane, RouterProtocol, create_call,
                              observe_child, text_result, tool_result)
from .test_send_material_sources import (Authority, query_call, query_tool,
                                         send_to_parent)

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
PARENT_MARKER = "Chat briefly."
PROBE_MARKER = "Probe deeply."
DEEP_MARKER = "Deep child path."
DEEPER_MARKER = "Deepest child path."
DELEGATION = {"maxGeneration": 3, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": PROBE_MARKER,
                                    "tools": ["query"], "end": END_SCHEMA},
                          "deep": {"model": "prov/text",
                                   "instructions": DEEP_MARKER,
                                   "tools": ["query", "lookup"],
                                   "end": END_SCHEMA},
                          "deeper": {"model": "prov/text",
                                     "instructions": DEEPER_MARKER,
                                     "tools": ["lookup"], "end": END_SCHEMA}}}
END = tool_result(("end", '{"answer": "ok"}'))
RESUMED = tool_result(("end", '{"answer": "resumed"}'))
RESUMED_ANSWER = {"answer": "resumed"}
PARENT_ANSWER = "done"
INTERNAL = "Internal message from conversation"


def lookup_tool():
    """One second read tool whose material comes from its own source."""
    return define_tool(name="lookup", description="Look the other record up",
                       parameters={"type": "object"},
                       execute=lambda _context: {"found": "the other record"},
                       sources=["doc:b"])


def lookup_call():
    """A scripted ordinary call of the second source-carrying tool."""
    return tool_result(("lookup", "{}"))


def create_deeper(key):
    """A scripted create of one great-grandchild under the ``deeper`` target."""
    return tool_result(("conversation_create",
                        json.dumps({"key": key, "target": "deeper",
                                    "material": "dig"})))


class ChildBlockedColdRecoverTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-child-cold-")
        self.data_dir = Path(self._temp.name)
        self._servers = []
        self._copies = []
        self.authority = Authority()

    async def asyncTearDown(self):
        for server in self._servers:
            await server.close()
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp.cleanup()

    @staticmethod
    def _channel():
        """The delegating channel: one parent face and three child targets."""
        return define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["query", "lookup"],
            delegation=DELEGATION)

    def _open(self, protocol, *, data_dir=None, session_id=None,
              authority=None):
        """One server over a volume and the session this test drives."""
        server = create_agent_server(
            data_dir=data_dir or self.data_dir, channels=[self._channel()],
            providers=[PROVIDER],
            authorize=self.authority if authority is None else authority,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[query_tool(), lookup_tool()])
        self._servers.append(server)
        return (server,
                server.create_session(channel="chat",
                                      session_id=session_id or str(uuid4()),
                                      principal=PRINCIPAL))

    async def _close(self, server) -> None:
        self._servers.remove(server)
        await server.close()

    def _freeze(self, session) -> Path:
        """Freeze one session's log and its artifacts into a volume of its own.

        The copy carries the response artifacts too: a large body lives beside
        the log under a content address, so a log copied alone does not read.
        """
        directory = Path(tempfile.mkdtemp(prefix="solaris-child-cold-copy-"))
        self._copies.append(directory)
        source = self.data_dir / "chat" / (session.session_id + ".jsonl")
        target = directory / "chat" / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(source.read_bytes())
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts,
                            target.with_name(target.stem + ".artifacts"))
        return directory

    @staticmethod
    def _records(session, prefix) -> dict:
        """The latest committed value of every record under one id prefix."""
        return {key: value for key, value in session.journal.records.items()
                if key.startswith(prefix)}

    @staticmethod
    def _committed(session, name) -> dict:
        """One child conversation's latest record, by its delegation key."""
        for value in ChildBlockedColdRecoverTests._records(
                session, "conversation:child:").values():
            if value.get("delegationKey") == name:
                return value
        raise AssertionError("child not created: " + name)

    @staticmethod
    def _child(session, name):
        """One child conversation's carrier, by its delegation key."""
        for carrier in session._children.values():
            if carrier.conversation.get("delegationKey") == name:
                return carrier
        raise AssertionError("child not created: " + name)

    @staticmethod
    def _deliveries(session, carrier) -> list:
        """The delivery state of every message one conversation received."""
        return [item["delivery"] for item in session._inbox.values()
                if item.get("targetKey") == carrier.key]

    @staticmethod
    def _internal(carrier) -> list:
        return [entry for entry in carrier.history()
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

    async def _blocked(self, submission) -> None:
        """Wait for the checkpoint this tree is supposed to stop on."""
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})

    async def _receiver_blocks(self, session, submission, gate) -> None:
        """Block the parent input on one pending message from its child."""
        await self._eventually(lambda: self._records(session, "inbox:"))
        self.authority.lose("doc:a")
        gate.set()
        await self._blocked(submission)

    async def test_a_cold_reopen_redrives_the_parked_child_once(self):
        """The reopened position re-arms the child it parked, exactly once."""
        gate = asyncio.Event()
        parent = Lane([create_call("a"), observe_child(),
                       text_result(PARENT_ANSWER)])
        child = Lane([create_deep("g"), (gate, END), RESUMED])
        grandchild = Lane([query_call(), send_to_parent("relay me"), END])
        server, session = self._open(RouterProtocol(
            {PARENT_MARKER: parent, PROBE_MARKER: child,
             DEEP_MARKER: grandchild}))
        submission = await session.submit(request_id="r1", content="go")
        await self._receiver_blocks(session, submission, gate)
        # 崩溃前的形状:检查点在父输入上,child 仍 working、消息仍 pending。
        parked = self._child(session, "a")
        self.assertEqual(self._committed(session, "a")["status"], "working")
        self.assertEqual(self._deliveries(session, parked), ["pending"])
        self.assertEqual(self._internal(parked), [])
        volume = self._freeze(session)
        await self._close(server)

        cold = RouterProtocol({PARENT_MARKER: Lane([text_result(PARENT_ANSWER)]),
                               PROBE_MARKER: Lane([RESUMED]),
                               DEEP_MARKER: Lane([])})
        _server, restored = self._open(cold, data_dir=volume,
                                       session_id=session.session_id,
                                       authority=Authority())
        parked = self._child(restored, "a")
        self.assertEqual(self._committed(restored, "a")["status"], "working")
        # 冷开后这棵树没有任何活驱动:这正是 resume_parked 只重驱的条件。
        self.assertIsNone(parked.task)
        self.assertEqual([carrier.task for carrier in restored._children.values()
                          if carrier.task is not None], [])
        self.assertTrue(restored.recover())
        # 重建点:重开同一位置之后,该 child 的驱动立即被重新建立。
        self.assertIsNotNone(parked.task)
        self.assertFalse(parked.task.done())
        regained = await restored.submit(request_id="r1",
                                         content="ignored on replay")
        self.assertEqual(await asyncio.wait_for(regained.wait(), 3),
                         {"status": "completed", "output": PARENT_ANSWER})
        # 消息在下一边界消费恰一次,child 以自己的 end 候选正常完成。
        self.assertEqual(self._committed(restored, "a")["status"], "completed")
        self.assertEqual(self._committed(restored, "a")["candidate"],
                         RESUMED_ANSWER)
        self.assertEqual(restored.journal.records["turn:" + parked.turn_id]
                         ["status"], "completed")
        self.assertEqual(self._deliveries(restored, parked), ["consumed"])
        internal = self._internal(parked)
        self.assertEqual(len(internal), 1)
        self.assertEqual(internal[0]["sources"], ["doc:a"])
        self.assertEqual(cold.lanes[PROBE_MARKER].streams, 1)

        # 重复 recover:零新驱动、零新请求、零重复消费。
        drive = parked.task
        dispatches = cold.calls
        self.assertFalse(restored.recover())
        self.assertIs(parked.task, drive)
        self.assertEqual(cold.calls, dispatches)
        self.assertEqual(self._deliveries(restored, parked), ["consumed"])
        self.assertEqual(len(self._internal(parked)), 1)

    async def test_a_cold_reopen_leaves_a_refused_child_alone(self):
        """A decided refusal stays that child's terminal, never re-driven."""
        gate = asyncio.Event()
        refusal = asyncio.Event()
        parent = Lane([create_call("a"), observe_child(),
                       text_result(PARENT_ANSWER)])
        child = Lane([create_deep("g"), (gate, END), RESUMED])
        # g 读 doc:a 后转发给 a(该消息让 a 停在未知来源上),自己再等 h 的
        # doc:b 消息落定后被明确拒绝,于是同一输入下留下已终结的 child。
        deep = Lane([create_deeper("h"), query_call(),
                     send_to_parent("relay me"), (refusal, END)])
        deeper = Lane([lookup_call(), send_to_parent("relay me"), END])
        server, session = self._open(RouterProtocol(
            {PARENT_MARKER: parent, PROBE_MARKER: child, DEEP_MARKER: deep,
             DEEPER_MARKER: deeper}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(
            lambda: {"a", "g", "h"} <= {carrier.conversation["delegationKey"]
                                        for carrier in session._children.values()})
        refused = self._child(session, "g")
        await self._eventually(
            lambda: self._deliveries(session, refused) == ["pending"])
        # 明确拒绝先落定:h 的消息被丢下,child 以 conversation-forbidden 收束。
        self.authority.deny("doc:b")
        refusal.set()
        await self._eventually(
            lambda: self._committed(session, "g")["status"] == "failed")
        self.assertEqual(self._committed(session, "g")["code"],
                         "conversation-forbidden")
        self.assertEqual(self._deliveries(session, refused), ["discarded"])
        # 同一个父输入随后停在 a 的未知来源上。
        receiver = self._child(session, "a")
        await self._eventually(
            lambda: self._deliveries(session, receiver) == ["pending"])
        self.authority.lose("doc:a")
        gate.set()
        await self._blocked(submission)
        self.assertEqual(self._committed(session, "a")["status"], "working")
        self.assertEqual(self._committed(session, "h")["status"], "completed")
        volume = self._freeze(session)
        await self._close(server)

        cold = RouterProtocol({PARENT_MARKER: Lane([text_result(PARENT_ANSWER)]),
                               PROBE_MARKER: Lane([RESUMED]),
                               DEEP_MARKER: Lane([]), DEEPER_MARKER: Lane([])})
        _server, restored = self._open(cold, data_dir=volume,
                                       session_id=session.session_id,
                                       authority=Authority())
        receiver = self._child(restored, "a")
        refused = self._child(restored, "g")
        self.assertIsNone(receiver.task)
        self.assertIsNone(refused.task)
        self.assertTrue(restored.recover())
        # 只有 parked child 被重建:已拒绝的 child 不取得驱动。
        self.assertIsNotNone(receiver.task)
        self.assertIsNone(refused.task)
        regained = await restored.submit(request_id="r1",
                                         content="ignored on replay")
        self.assertEqual(await asyncio.wait_for(regained.wait(), 3),
                         {"status": "completed", "output": PARENT_ANSWER})
        self.assertEqual(self._committed(restored, "a")["status"], "completed")
        self.assertEqual(self._committed(restored, "a")["candidate"],
                         RESUMED_ANSWER)
        # 明确拒绝的终态与它丢弃的消息都不被冷恢复改写,也没有新模型请求。
        self.assertEqual(self._committed(restored, "g")["status"], "failed")
        self.assertEqual(self._committed(restored, "g")["code"],
                         "conversation-forbidden")
        self.assertEqual(self._deliveries(restored, refused), ["discarded"])
        self.assertEqual(self._deliveries(restored, receiver), ["consumed"])
        self.assertEqual(len(self._internal(receiver)), 1)
        self.assertEqual(self._internal(refused), [])
        self.assertEqual((cold.lanes[DEEP_MARKER].streams,
                          cold.lanes[DEEPER_MARKER].streams), (0, 0))
