"""Send source closure: call-record sources, ask material and artifact producers.

A send freezes the material its sender already touched. The sender's own
committed receipts are the authority for that set: every dispatched call saves
the sources in effect when it ran, so a system receipt whose result carries
another conversation's material (``conversation_message`` ask) and a
``read_artifact`` receipt whose material belongs to its producer keep the
original sources. A later tool-face refresh therefore cannot erase the sources
of a receipt that is already in history, and a receiver without current
``read`` of that material refuses the delivery at admission.

These tests drive the real ``conversation_message`` entry, a real child tree
and the committed journal facts. Protocol doubles come from ``test_delegation``;
``Authority`` and the ``query`` fixture come from ``test_send_material_sources``.
"""

import asyncio
import hashlib
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool)
from solaris_agent.core.conversation.delegation import message
from solaris_agent.records.read_sources import call_sources

from .fakes import FakeProtocol, PROVIDER, PRINCIPAL
from .test_delegation import (CHILD_MARKER, CONVERSATION_ID, PARENT_MARKER,
                              Lane, RouterProtocol, create_call, message_call,
                              observe_child, text_result, tool_result)
from .test_send_material_sources import Authority, query_call

END = tool_result(("end", '{"answer": "ok"}'))
DEEP_MARKER = "Take the deep path."
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
DELEGATION = {"maxGeneration": 3, "maxChildren": 8,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA},
                          "deep": {"model": "prov/text",
                                   "instructions": DEEP_MARKER,
                                   "end": END_SCHEMA}}}


def private_query_tool():
    """One child read tool whose material is private to its reader."""
    return define_tool(name="query", description="Look one record up",
                       parameters={"type": "object"},
                       execute=lambda _context: {"found": "the record"},
                       sources=["doc:private"])


def big_query_tool(blob):
    """One read tool whose evidence is large enough to become an artifact."""
    return define_tool(name="query", description="Look one record up",
                       parameters={"type": "object"},
                       execute=lambda _context: {"blob": blob},
                       sources=["doc:a"])


def create_deep(key):
    """A scripted create of one ``deep`` child of the current conversation."""
    return tool_result(("conversation_create",
                        json.dumps({"key": key, "target": "deep",
                                    "material": "dig"})))


def send_to_first_child(content):
    """A scripted send to the caller's first created child, not the newest."""
    def build(request):
        identifiers = [CONVERSATION_ID.search(entry.get("content", "")).group(1)
                       for entry in request["payload"]["messages"]
                       if entry.get("role") == "tool"
                       and CONVERSATION_ID.search(entry.get("content", ""))]
        return tool_result(("conversation_message",
                            json.dumps({"mode": "send",
                                        "conversationId": identifiers[0],
                                        "content": content})))
    return build


class SendSourceClosureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-send-closure-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.authority = Authority()

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, tool=None, session_id=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION,
            tools=["query"])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authority,
            resolve_credential=lambda _principal, _reference: "token",
            protocol=protocol,
            registered_tools=[tool or private_query_tool()])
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

    def _call_error(self, session, name):
        for record in self._records(session, "call:").values():
            if record.get("name") == name and record.get("error"):
                return record["error"]
        return None

    def _call(self, session, name):
        return next(record for record in self._records(session, "call:").values()
                    if record.get("name") == name and record.get("status") == "succeeded")

    @staticmethod
    def _carrier(session):
        children = list(session._children.values())
        if not children:
            raise AssertionError("no child conversation yet")
        return children[0]

    @staticmethod
    async def _eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    async def test_an_ask_receiver_without_read_loses_the_send(self):
        reader_gate = asyncio.Event()
        parent = Lane([create_deep("reader"), create_call("a"),
                       observe_child(), message_call("ask", "what did you find?"),
                       send_to_first_child("relay it on"), text_result("done")])
        child = Lane([query_call(), END,
                      text_result("the child found the record")])
        reader = Lane([(reader_gate, END)])
        self.authority.deny("doc:private")
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child,
                                               DEEP_MARKER: reader}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(
            lambda: self._call_error(session, "conversation_message"))
        refused = self._call_error(session, "conversation_message")
        # 父级已经把 child 的 doc:private 材料读进自己的回答:send 必须按同一
        # 来源检查接收方,无读权即拒绝且零收件
        self.assertEqual(refused["code"], "conversation-forbidden")
        self.assertEqual(refused["details"]["constraint"], "material-read")
        self.assertEqual(self._records(session, "inbox:"), {})
        # ask 的 call 记录在派发时保存了这次读取的材料来源
        self.assertEqual(self._call(session, "conversation_message")["sources"],
                         ["doc:private"])
        reader_gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})

    async def test_an_ask_receiver_with_read_keeps_the_material(self):
        reader_gate = asyncio.Event()
        parent = Lane([create_deep("reader"), create_call("a"),
                       observe_child(), message_call("ask", "what did you find?"),
                       send_to_first_child("relay it on"), text_result("done")])
        child = Lane([query_call(), END,
                      text_result("the child found the record")])
        reader = Lane([(reader_gate, END), END])
        session_id = str(uuid4())
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child,
                                               DEEP_MARKER: reader}),
                               session_id=session_id)
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        entry = next(iter(self._records(session, "inbox:").values()))
        self.assertEqual(entry["sources"], ["doc:private"])
        reader_gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        # 接收方在自己的边界消费:entry 的冻结来源与消费后的记录一致
        consumed = next(iter(self._records(session, "inbox:").values()))
        self.assertEqual(consumed["delivery"], "consumed")
        self.assertEqual(consumed["sources"], ["doc:private"])
        await self.server.close()
        self.server = None
        # 冷重放继续用 call 记录的来源冻结,不依赖当次进程内的定义表
        reopened = self._create(FakeProtocol(), session_id=session_id)
        self.assertEqual(message.sent_sources(reopened, reopened,
                                              {"turnId": "another-turn"}),
                         ["doc:private"])

    async def test_a_read_artifact_send_keeps_the_producer_sources(self):
        blob = "x" * 9000
        serialized = json.dumps({"blob": blob}, ensure_ascii=False,
                                separators=(",", ":")).encode()
        reference = hashlib.sha256(serialized).hexdigest()
        read_arguments = json.dumps({"artifactRef": reference, "offset": 0,
                                     "limit": 4})
        grandchild_gate = asyncio.Event()
        send_gate, send_ready = asyncio.Event(), asyncio.Event()

        def parked_send(request):
            send_ready.set()
            return message_call("send", "relay the artifact")(request)

        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        child = Lane([query_call(),
                      tool_result(("read_artifact", read_arguments)),
                      create_deep("g"),
                      (send_gate, parked_send),
                      END])
        grandchild = Lane([(grandchild_gate, END)])
        self.authority.deny("doc:a")
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child,
                                               DEEP_MARKER: grandchild}),
                               tool=big_query_tool(blob))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(send_ready.is_set)
        # producer 的当前定义已从注册面移除:回执仍按派发时保存的来源检查
        patcher = mock.patch.object(session, "_definitions", return_value=[])
        patcher.start()
        try:
            send_gate.set()
            await self._eventually(
                lambda: self._call_error(session, "conversation_message"))
        finally:
            patcher.stop()
        refused = self._call_error(session, "conversation_message")
        # read_artifact 读到的是 producer 的材料:转述给孙级仍按 doc:a 检查
        self.assertEqual(refused["code"], "conversation-forbidden")
        self.assertEqual(refused["details"]["constraint"], "material-read")
        self.assertEqual(self._records(session, "inbox:"), {})
        self.assertEqual(self._call(session, "read_artifact")["sources"], ["doc:a"])
        # 旧记录没有 sources 时仍沿 artifactRef 反查 producer 的冻结来源
        carrier = self._carrier(session)
        view = session._history_snapshot()
        messages = session._history_messages(view, carrier.conversation["key"])
        receipt = next(entry for entry in messages
                       if entry.get("role") == "tool"
                       and entry.get("name") == "read_artifact")
        legacy = replace(view, records={
            key: ({name: item for name, item in value.items() if name != "sources"}
                  if key == "call:" + receipt["callRef"] else value)
            for key, value in view.records.items()})
        self.assertEqual(
            message._receipt_sources(session, receipt, messages, legacy.records),
            ["doc:a"])
        grandchild_gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})

    async def test_a_refreshed_producer_still_bounds_the_artifact_read(self):
        blob = "x" * 9000
        serialized = json.dumps({"blob": blob}, ensure_ascii=False,
                                separators=(",", ":")).encode()
        reference = hashlib.sha256(serialized).hexdigest()
        read_arguments = json.dumps({"artifactRef": reference, "offset": 0,
                                     "limit": 4})
        read_gate, read_ready = asyncio.Event(), asyncio.Event()

        def parked_read(_request):
            read_ready.set()
            return tool_result(("read_artifact", read_arguments))

        def authorize(access):
            tool = access.get("tool") or {}
            if (access.get("action") == "read"
                    and tool.get("name") == "read_artifact"):
                return access.get("sources") != ["doc:a"]
            return True

        self.authority = authorize
        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        child = Lane([query_call(),
                      (read_gate, parked_read),
                      END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}),
                               tool=big_query_tool(blob))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(read_ready.is_set)
        # producer 的当前定义已删除,读取仍按 call 记录的 doc:a 做原资源授权
        with mock.patch.object(session, "_definitions", return_value=[]):
            read_gate.set()
            await self._eventually(
                lambda: self._call_error(session, "read_artifact"))
        denied = self._call_error(session, "read_artifact")
        self.assertEqual(denied["code"], "forbidden")
        self.assertEqual(denied["details"]["constraint"], "material-read")
        self.assertEqual(denied["details"]["sourceTool"], "query")
        # 派发拒绝已经把 producer 的 doc:a 冻在这条 call 上。下一轮模型上下文
        # 按该冻结来源再做当前 read，同一宿主因此拒绝，turn 不能再完成。
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "forbidden"})

    async def test_a_refreshed_tool_face_keeps_the_recorded_sources(self):
        send_gate, send_ready, child_gate = (asyncio.Event(), asyncio.Event(),
                                             asyncio.Event())

        def parked_send(request):
            send_ready.set()
            return message_call("send", "focus")(request)

        parent = Lane([create_call("a"), query_call(),
                       (send_gate, parked_send), text_result("done")])
        child = Lane([(child_gate, END)])
        self.authority.deny("doc:private")
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(send_ready.is_set)
        # 工具定义从当前注册面移除:历史回执仍用派发时保存的来源
        patcher = mock.patch.object(session, "_definitions", return_value=[])
        patcher.start()
        try:
            send_gate.set()
            await self._eventually(
                lambda: self._call_error(session, "conversation_message"))
        finally:
            patcher.stop()
        refused = self._call_error(session, "conversation_message")
        self.assertEqual(refused["code"], "conversation-forbidden")
        self.assertEqual(refused["details"]["constraint"], "material-read")
        self.assertEqual(self._records(session, "inbox:"), {})
        self.assertEqual(self._call(session, "query")["sources"], ["doc:private"])
        # 旧记录缺字段仍合法:回退 session 记录里冻结的 toolSources;当前定义
        # 已不存在也不再缩减为空的来源集合
        view = session._history_snapshot()
        messages = session._history_messages(view, session.conversation["key"])
        receipt = next(entry for entry in messages
                       if entry.get("role") == "tool" and entry.get("name") == "query")
        stripped = replace(view, records={
            key: ({name: item for name, item in value.items() if name != "sources"}
                  if key == "call:" + receipt["callRef"] else value)
            for key, value in view.records.items()})
        self.assertEqual(
            message._receipt_sources(session, receipt, messages, stripped.records),
            ["doc:private"])
        with mock.patch.object(session, "_definitions", return_value=[]):
            self.assertEqual(
                message._receipt_sources(session, receipt, messages,
                                         stripped.records), ["doc:private"])
        child_gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})


class CallRecordSourceTests(unittest.TestCase):
    def test_optional_sources_are_validated_and_absent_is_legacy(self):
        self.assertIsNone(call_sources({"callRef": "ref"}))
        self.assertEqual(call_sources({"sources": []}), [])
        self.assertEqual(call_sources({"sources": ["doc:a", "doc:b"]}),
                         ["doc:a", "doc:b"])
        for value in ({"sources": None}, {"sources": "doc:a"},
                      {"sources": ["doc:a", "doc:a"]}, {"sources": [""]},
                      {"sources": [1]}):
            with self.assertRaises(ServiceError) as raised:
                call_sources(value)
            self.assertEqual(raised.exception.code, "corrupt-session")


if __name__ == "__main__":
    unittest.main()
