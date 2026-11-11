"""A deferred child completion keeps the internal message it claimed first.

A child that finishes while a deliverable internal message is still pending
defers its completion: ``wait_graph.ready_to_finish`` claims the message into
the child history and the next round judges it. The end receipt was staged
before that claim, so it must be committed against the conversation's current
count — committing the count it saw when it was staged overwrites the claimed
message while the inbox still records it as consumed.

These tests drive the real entries: the channel's coordination tools, the
child's own completion gate, ``message.consume`` at the batch boundary and the
durable journal read back. Protocol doubles and scripted lanes come from
``test_delegation``; the source-carrying tool and ``send_to_parent`` come from
``test_send_material_sources``.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, Lane, PARENT_MARKER, RouterProtocol,
                              create_call, text_result, tool_result)
from .test_send_material_sources import query_call, query_tool, send_to_parent

INTERNAL = "Internal message from conversation"
DEEP_MARKER = "Dig one level deeper."
END = tool_result(("end", '{"answer": "ok"}'))
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA},
                          "deep": {"model": "prov/text",
                                   "instructions": DEEP_MARKER,
                                   "end": END_SCHEMA}}}


def create_deep(key):
    """A scripted create of one grandchild under the ``deep`` target."""
    return tool_result(("conversation_create",
                        json.dumps({"key": key, "target": "deep",
                                    "material": "dig"})))


class ChildDeferredMessageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(
            prefix="solaris-deferred-child-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION, tools=["query"])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "test-secret",
            protocol=protocol, registered_tools=[query_tool()])
        return self.server.create_session(channel="chat",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _journal(self, session):
        path = (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))
        return [json.loads(line) for line in path.read_text(encoding="utf-8")
                .splitlines()]

    def _records(self, session, prefix):
        latest = {}
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    def _counts(self, session, record):
        """Every committed message count of one conversation, in batch order."""
        counts = []
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"] == record["key"]:
                    counts.append(change["value"]["messageCount"])
        return counts

    def _history(self, session, record):
        """The child's committed physical messages, in index order."""
        prefix = "message:" + record["conversationId"] + ":"
        return sorted(self._records(session, prefix).values(),
                      key=lambda item: item["index"])

    @staticmethod
    def _deliveries(session):
        return [item["delivery"] for item in session._inbox.values()]

    @staticmethod
    def _internal(history):
        return [entry for entry in history
                if entry.get("role") == "user"
                and INTERNAL in str(entry.get("content", ""))]

    @staticmethod
    def _end_receipts(history):
        return [entry for entry in history
                if entry.get("role") == "tool" and entry.get("name") == "end"]

    @staticmethod
    async def _eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    def _child_record(self, session, delegation_key):
        """The committed record of the child created under one stable key."""
        records = self._records(session, "conversation:child:")
        found = [value for value in records.values()
                 if value.get("delegationKey") == delegation_key]
        if len(found) != 1:
            raise AssertionError(
                "expected exactly one child for " + delegation_key)
        return found[0]

    async def test_a_deferred_child_end_keeps_the_message_it_claimed(self):
        gate = asyncio.Event()
        parent = Lane([create_call("a"), text_result("done")])
        child = Lane([create_deep("g"), (gate, END), END])
        grandchild = Lane([query_call(), send_to_parent("relay me"), END])
        protocol = RouterProtocol({PARENT_MARKER: parent,
                                   CHILD_MARKER: child,
                                   DEEP_MARKER: grandchild})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        record = self._child_record(session, "a")
        # 消息在 child 的模型轮内接纳:此刻只 pending,尚未进入历史
        self.assertEqual(self._deliveries(session), ["pending"])
        self.assertEqual(self._internal(self._history(session, record)), [])
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})
        history = self._history(session, record)
        record = self._records(session, "conversation:child:")[record["key"]]
        # 消费消息与推迟的 end 回执都在 child 历史里,index 连续且不冲突
        self.assertEqual([entry["index"] for entry in history],
                         list(range(len(history))))
        internal = self._internal(history)
        self.assertEqual(len(internal), 1, "the claimed message is not lost")
        self.assertEqual(internal[0]["sources"], ["doc:a"])
        self.assertEqual(record["messageCount"], len(history))
        self.assertEqual(record["messageCount"], 9)
        # 推迟的 end 回执落在被 claim 的消息之后,而不是覆盖它
        receipts = self._end_receipts(history)
        self.assertEqual(len(receipts), 2)
        self.assertEqual(receipts[0]["index"], internal[0]["index"] + 1)
        self.assertEqual(receipts[-1]["index"], record["messageCount"] - 1)
        self.assertEqual(self._deliveries(session), ["consumed"])
        # 两个 end 声明各有恰一条回执,且都落在自己的成功 call 记录上
        declared = [call for entry in history
                    if entry.get("role") == "assistant"
                    for call in entry.get("toolCalls", ())
                    if call["name"] == "end"]
        self.assertEqual(sorted(call["callRef"] for call in declared),
                         sorted(entry["callRef"] for entry in receipts))
        calls = self._records(session, "call:")
        for call in declared:
            self.assertEqual(calls["call:" + call["callRef"]]["status"],
                             "succeeded")
        # 每次提交恰推进一格:consume 与推迟回执各算一次,没有回退或跳号
        counts = self._counts(session, record)
        self.assertEqual(counts, list(range(2, record["messageCount"] + 1)))
        # 随后下一轮带着已消费消息与推迟回执正常完成
        requests = [request for request in protocol.requests
                    if CHILD_MARKER in
                    request["payload"]["messages"][0]["content"]]
        self.assertEqual(len(requests), 3)
        after = requests[-1]["payload"]["messages"]
        self.assertEqual(len(self._internal(after)), 1)
        self.assertEqual([entry.get("name") for entry in after
                          if entry.get("role") == "tool"],
                         ["conversation_create", "end"])
        self.assertEqual((record["status"], record["candidate"]),
                         ("completed", {"answer": "ok"}))

    async def test_a_plain_child_end_keeps_the_ordinary_history(self):
        parent = Lane([create_call("a"), text_result("done")])
        child = Lane([END])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})
        record = self._records(session, "conversation:child:")
        self.assertEqual(len(record), 1)
        record = next(iter(record.values()))
        history = self._history(session, record)
        self.assertEqual([entry["role"] for entry in history],
                         ["system", "user", "assistant", "tool"])
        self.assertEqual([entry["index"] for entry in history], [0, 1, 2, 3])
        self.assertEqual(record["messageCount"], 4)
        self.assertEqual(self._internal(history), [])
        self.assertEqual(self._deliveries(session), [])
        self.assertEqual((record["status"], record["candidate"]),
                         ("completed", {"answer": "ok"}))
