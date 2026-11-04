"""Delivery layer tests (F8.5): the shared segments and the claim boundary.

The two input paths keep their own record shapes but run the same mechanism,
so these tests drive both through their real entries — `session.submit` and
`conversation_message(send)` — and then read what the durable facts say: a
claim interrupted before or after its commit neither loses nor repeats a
message, and a message accepted while a set is being resolved waits for the
next claim.

Every scenario first parks the target child inside its own model round. The
receiver claims at a round boundary, so that parking is what makes the
accepted-but-unconsumed window deterministic instead of a race.

Scripted protocol doubles come from `test_delegation` (the delegation paths
need the same lane routing); nothing in that module is changed here.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel
from solaris_agent.core.conversation import inbox as inbox_module
from solaris_agent.core.conversation.delegation import message

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              text_result, tool_result)

END = tool_result(("end", '{"answer": "ok"}'))
INTERNAL = "Internal message from conversation"


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-delivery-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, session_id=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="chat",
                                          session_id=session_id or str(uuid4()),
                                          principal=PRINCIPAL)

    async def _reopen(self, session_id):
        """Close the current server, then reopen the same session from its log."""
        if self.server is not None:
            await self.server.close()
            self.server = None
        return self._create(FakeProtocol(), session_id=session_id)

    def _journal(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text(encoding="utf-8")
                .splitlines()]

    def _records(self, session, prefix):
        """The latest record values under one journal id prefix."""
        latest = {}
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    @staticmethod
    def _carrier(session):
        children = list(session._children.values())
        if not children:
            raise AssertionError("no child conversation yet")
        return children[0]

    @staticmethod
    def _pending(session, carrier):
        return [item for item in session._inbox.values()
                if item["targetTurn"] == carrier.turn_id
                and item["delivery"] == "pending"]

    @staticmethod
    def _internal(carrier):
        return [entry for entry in carrier.history()
                if INTERNAL in str(entry.get("content", ""))]

    @staticmethod
    async def _eventually(predicate, timeout=3.0):
        """Wait for a fact the concurrent path is about to commit."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    async def _parked_child(self, session, child):
        """Wait until the child is parked inside its own first model round."""
        await self._eventually(lambda: child.streams >= 1)
        return self._carrier(session)

    async def test_both_paths_admit_through_the_shared_mechanism(self):
        parent = Lane([create_call("a"), message_call("send", "focus"),
                       text_result("done")])
        child = Lane([END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                              CHILD_MARKER: child}))
        observed = []
        original = inbox_module.deliver

        def spy(target, *, locate, accept, authorize=None):
            result = original(target, locate=locate, accept=accept,
                              authorize=authorize)
            observed.append({"target": target,
                             "authorize": authorize is not None,
                             "wakeup": result["wakeup"]})
            return result

        with mock.patch.object(inbox_module, "deliver", side_effect=spy):
            submission = await session.submit(request_id="r1", content="go")
            self.assertEqual(await submission.wait(),
                             {"status": "completed", "output": "done"})
        # 人的输入走 next-turn(唤醒、接纳段不新增授权检查),
        # 机器投递走 next-step(不唤醒、保留材料 read 检查)
        self.assertEqual(observed, [
            {"target": inbox_module.NEXT_TURN, "authorize": False,
             "wakeup": True},
            {"target": inbox_module.NEXT_STEP, "authorize": True,
             "wakeup": False},
        ])

    async def test_the_two_record_shapes_stay_separate(self):
        parent = Lane([create_call("a"), message_call("send", "focus"),
                       text_result("done")])
        child = Lane([END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                              CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        # 人的输入是公开业务事实:持久 input 记录,并驱动 view 状态
        self.assertEqual(list(self._records(session, "input:")), ["input:r1"])
        self.assertEqual(session.view()["status"], "completed")
        page = session.messages(limit=200)
        self.assertIn("go", [entry["content"] for entry in page["messages"]])
        self.assertFalse(any(INTERNAL in str(entry.get("content", ""))
                             for entry in page["messages"]))
        # 机器投递是内部协调事实:不进公开投影,只在目标自己的历史里
        inbox = self._records(session, "inbox:")
        self.assertEqual([item["delivery"] for item in inbox.values()],
                         ["consumed"])
        self.assertNotIn("inbox", session.view())
        self.assertNotIn(INTERNAL, json.dumps(page))
        self.assertEqual(len(self._internal(self._carrier(session))), 1)

    async def test_crash_after_admission_claims_once_on_resume(self):
        session_id = str(uuid4())
        parked = asyncio.Event()
        parent = Lane([create_call("a"), (parked, message_call("send", "focus")),
                       text_result("done")])
        child = Lane([(asyncio.Event(), END), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                              CHILD_MARKER: child}),
                               session_id=session_id)
        await session.submit(request_id="r1", content="go")
        await self._parked_child(session, child)
        parked.set()
        await self._eventually(lambda: self._pending(
            session, self._carrier(session)))
        await self.server.close()
        self.server = None
        # 崩溃在"接纳后、消费前":消息仍 pending,目标仍 working、历史无内部消息
        resumed = await self._reopen(session_id)
        carrier = self._carrier(resumed)
        self.assertEqual(len(self._pending(resumed, carrier)), 1)
        self.assertEqual(self._internal(carrier), [])
        self.assertTrue(message.consume(resumed, carrier, carrier.turn_id))
        self.assertEqual(len(self._internal(carrier)), 1)
        self.assertEqual([item["delivery"]
                          for item in self._records(resumed, "inbox:").values()],
                         ["consumed"])
        # 再次崩溃:已消费的事实让重启后的接收方不再追加
        again = await self._reopen(session_id)
        carrier = self._carrier(again)
        self.assertEqual(len(self._internal(carrier)), 1)
        self.assertFalse(message.consume(again, carrier, carrier.turn_id))
        self.assertEqual(len(self._internal(carrier)), 1)

    async def test_crash_after_consumption_does_not_append_again(self):
        session_id = str(uuid4())
        parent = Lane([create_call("a"), message_call("send", "focus"),
                       text_result("done")])
        child = Lane([END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                              CHILD_MARKER: child}),
                               session_id=session_id)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        carrier = self._carrier(session)
        self.assertEqual(len(self._internal(carrier)), 1)
        reopened = await self._reopen(session_id)
        carrier = self._carrier(reopened)
        # 崩溃在"消费后、下一次采样前":同一条消息不会被重复追加
        self.assertFalse(message.consume(reopened, carrier, carrier.turn_id))
        self.assertEqual(len(self._internal(carrier)), 1)
        self.assertEqual([item["delivery"]
                          for item in self._records(reopened, "inbox:").values()],
                         ["consumed"])

    async def test_promotion_claims_through_the_shared_segment(self):
        protocol = PendingProtocol(text="reply-1")
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        observed = []
        original = inbox_module.claim

        def spy(batch, conversation, marks, entries):
            claimed = original(batch, conversation, marks, entries)
            observed.append({"ids": [change["id"] for change in marks],
                             "entries": [entry["content"] for entry in entries],
                             "claimed": claimed})
            return claimed

        with mock.patch.object(inbox_module, "claim", side_effect=spy):
            protocol.release.set()
            self.assertEqual(await first.wait(),
                             {"status": "completed", "output": "reply-1"})
            self.assertEqual(await second.wait(),
                             {"status": "completed", "output": "reply-1"})
        # 队首推进即 next-turn 的 claim 边界:输入与 turn 修订 + 用户消息同批
        promoted = [item for item in observed if "input:r2" in item["ids"]]
        self.assertEqual(len(promoted), 1)
        self.assertTrue(promoted[0]["claimed"])
        self.assertEqual(promoted[0]["entries"], ["question-2"])
        self.assertTrue(any(identifier.startswith("turn:")
                            for identifier in promoted[0]["ids"]))
        # 空集合的边界不提交任何东西
        self.assertTrue(any(not item["claimed"] and not item["ids"]
                            for item in observed))

    async def test_a_message_accepted_while_resolving_waits_for_the_next_claim(
            self):
        parked = asyncio.Event()
        second = asyncio.Event()
        parent = Lane([create_call("a"), (parked, message_call("send", "first")),
                       (second, message_call("send", "second")),
                       text_result("done")])
        child = Lane([(asyncio.Event(), END), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                              CHILD_MARKER: child}))
        await session.submit(request_id="r1", content="go")
        carrier = await self._parked_child(session, child)
        parked.set()
        await self._eventually(lambda: self._pending(session, carrier))
        # 消费集合已快照;此时又到达一条新的 send
        turn = carrier.turn_id
        snapshot = message.pending_for(session, carrier, turn)
        self.assertEqual([item["content"] for item in snapshot], ["first"])
        second.set()
        await self._eventually(lambda: len(self._pending(session, carrier)) == 2)
        first = snapshot[0]
        batch = []
        marks = [{"id": "inbox:" + first["messageId"],
                  "value": {**first, "delivery": "consumed"}}]
        entries = [{"role": "user", "content": "snapshot material",
                    "turnId": turn}]
        self.assertTrue(inbox_module.claim(batch, carrier.conversation, marks,
                                           entries))
        session.journal.append(batch)
        session.apply_batch(batch)
        # 只标记本次已核对的消息;期间到达的新消息留给下一次消费
        self.assertEqual([item["delivery"]
                          for item in self._records(session, "inbox:").values()],
                         ["consumed", "pending"])
        self.assertEqual(carrier.history()[-1]["content"], "snapshot material")
        self.assertTrue(message.consume(session, carrier, turn))
        self.assertEqual([item["delivery"]
                          for item in self._records(session, "inbox:").values()],
                         ["consumed", "consumed"])
        released = carrier.history()[-1]
        self.assertIn(INTERNAL, released["content"])
        self.assertIn("second", released["content"])
        self.assertEqual(len(self._internal(carrier)), 1)
        self.assertFalse(message.consume(session, carrier, turn))
        self.assertEqual(len(self._internal(carrier)), 1)


if __name__ == "__main__":
    unittest.main()