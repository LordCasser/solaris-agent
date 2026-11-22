"""Send material sources: freeze at admission, recheck at consumption.

A send freezes the material the sender already touched or relayed plus the
skills its input selected, checks the receiver's current ``read`` of that set
at admission, stores it on the inbox entry in the same batch as the accepted
receipt, and rechecks it for the receiver whenever the message would enter
the receiver's history. A message the receiver may no longer read can never
be consumed, so it leaves with the receiver's successful terminal instead of
holding that turn open. These tests drive the real entries — the channel's
``conversation_message`` tool, ``message.consume`` at a batch boundary and the
turn's own completion — and read the durable facts back.

Protocol doubles and scripted lanes come from ``test_delegation``; nothing in
that module is changed here.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool)
from solaris_agent.core.conversation.delegation import message

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, PARENT_ID, PARENT_MARKER, Lane,
                              RouterProtocol, _last_created_id, cancel_child,
                              create_call, message_call, text_result,
                              tool_result)

END = tool_result(("end", '{"answer": "ok"}'))
MAIN_DONE = text_result("ok")
INTERNAL = "Internal message from conversation"
GRANDCHILD_MARKER = "Dig deeper."
SKILL_BODY = "SKILLBODY_SEND_SOURCES_5c1d"
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
# 子级与孙级使用不同指令前缀,两条 lane 才能按真实对话分流(同一 instruction
# 的两代对话共用一个 lane,无法为孙级单独排脚本)。
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA},
                          "deep": {"model": "prov/text",
                                   "instructions": GRANDCHILD_MARKER,
                                   "end": END_SCHEMA}}}


def query_tool():
    """One read tool whose material comes from a single source."""
    return define_tool(name="query", description="Look one record up",
                       parameters={"type": "object"},
                       execute=lambda _context: {"found": "the record"},
                       sources=["doc:a"])


def query_call():
    """A scripted ordinary call of the source-carrying tool."""
    return tool_result(("query", "{}"))


def write_skill(root, name, body):
    """One skill directory holding its ``SKILL.md`` body."""
    directory = root.joinpath(*name.split("/"))
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "SKILL.md").write_text(body, encoding="utf-8")


class Authority:
    """The host's current authority: record every access, deny chosen reads.

    A denial is permanent (`deny`), one check long (`deny_once`), or starts
    after a number of further checks (`deny_after`). Only plain material reads
    — a read of an explicit source set with no tool — are decided here; every
    other access is allowed.
    """

    def __init__(self):
        self.seen = []
        self.denied = set()
        self.once = set()
        self.unavailable = set()
        self.after = []
        self.source_checks = 0

    def __call__(self, access):
        self.seen.append(access)
        if access.get("action") != "read" or "tool" in access:
            return True
        sources = access.get("sources")
        if not sources:
            return True
        names = set(sources)
        self.source_checks += 1
        if names & self.once:
            self.once -= names
            return False
        if names & self.unavailable:
            return None
        if names & self.denied:
            return False
        if any(self.source_checks > allowed and names & revoked
               for allowed, revoked in self.after):
            return False
        return True

    def deny(self, *sources):
        """Revoke current read of these sources from now on."""
        self.denied.update(sources)

    def deny_once(self, *sources):
        """Refuse exactly the next source check that names one of these."""
        self.once.update(sources)

    def deny_after(self, checks, *sources):
        """Keep read of these sources for the next `checks` source checks."""
        self.after.append((self.source_checks + checks, set(sources)))

    def lose(self, *sources):
        """Make the decision unavailable for these sources from now on."""
        self.unavailable.update(sources)

    def source_reads(self):
        """The plain material reads: one source set, no tool, no model."""
        return [access for access in self.seen
                if access.get("action") == "read" and access.get("sources")
                and "tool" not in access]


def relay_and_revoke(authority, *revoked, once=False):
    """A send to the newest created child, after revoking read of sources."""
    def build(request):
        if once:
            authority.deny_once(*revoked)
        else:
            authority.deny(*revoked)
        return tool_result(("conversation_message",
                            json.dumps({"mode": "send",
                                        "conversationId":
                                            _last_created_id(request),
                                        "content": "relay this onward"})))
    return build


def send_to_parent(content):
    """A scripted send from a child conversation to its own parent."""
    def build(request):
        parent = PARENT_ID.search(
            request["payload"]["messages"][0]["content"]).group(1)
        return tool_result(("conversation_message",
                            json.dumps({"mode": "send",
                                        "conversationId": parent,
                                        "content": content})))
    return build


class SendMaterialSourceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-send-sources-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.authority = Authority()

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, session_id=None, tools=True, configuration=None,
                limits=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION,
            tools=["query"] if tools else None, configuration=configuration,
            limits=limits)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authority,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[query_tool()] if tools else None)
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

    def _receipt(self, session, name):
        page = session.messages(limit=200)
        return next(json.loads(entry["content"]) for entry in page["messages"]
                    if entry.get("role") == "tool" and entry.get("name") == name)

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

    async def test_a_receiver_without_read_loses_the_send(self):
        parent = Lane([create_call("a"), query_call(),
                       message_call("send", "focus"), text_result("done")])
        child = Lane([END])
        self.authority.deny("doc:a")
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        # 接收方对已接触工具来源的 read 被拒:send 明确失败,零收件事实
        sent = self._receipt(session, "conversation_message")
        self.assertEqual(sent["error"]["code"], "conversation-forbidden")
        child_id = self._receipt(session, "conversation_create")["conversationId"]
        self.assertEqual(sent["error"]["details"],
                         {"constraint": "material-read",
                          "conversationId": child_id})
        self.assertEqual(self._records(session, "inbox:"), {})
        # 拒绝沿原工具回执落地,双方都不因此失败
        self.assertEqual([record["status"] for record in
                          self._records(session, "conversation:child:").values()],
                         ["completed"])

    async def test_an_allowed_receiver_freezes_the_sources_on_the_entry(self):
        parent = Lane([create_call("a"), query_call(),
                       message_call("send", "focus"), text_result("done")])
        child = Lane([END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertTrue(self._receipt(session, "conversation_message")["accepted"])
        entry = next(iter(self._records(session, "inbox:").values()))
        # entry 冻结来源与发送方身份,消费后仍保留
        self.assertEqual(entry["sources"], ["doc:a"])
        self.assertEqual(entry["senderConversationId"],
                         session.conversation["conversationId"])
        self.assertEqual(entry["delivery"], "consumed")
        self.assertEqual(entry["targetKey"], self._carrier(session).key)
        self.assertIn("focus", self._internal(self._carrier(session))[0]["content"])
        # 接纳、消费与接收方派发各按 sources 询问一次 read;不要求来源工具
        # 属于接收方可执行工具集合,access 里也没有 tool
        self.assertEqual([access["sources"]
                          for access in self.authority.source_reads()],
                         [["doc:a"], ["doc:a"], ["doc:a"]])

    async def test_revoking_read_after_admission_blocks_consumption(self):
        parked = asyncio.Event()
        child_round = asyncio.Event()
        parent = Lane([create_call("a"), query_call(),
                       (parked, message_call("send", "focus")),
                       text_result("done")])
        child = Lane([(child_round, END), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: child.streams >= 1)
        parked.set()
        await self._eventually(lambda: self._records(session, "inbox:"))
        carrier = self._carrier(session)
        turn = carrier.turn_id
        frozen = json.dumps(self._child_requests(session, carrier))
        # 接纳后撤权:消费不接纳该消息,已冻结请求不变
        self.authority.deny("doc:a")
        self.assertFalse(message.consume(session, carrier, turn))
        self.assertEqual(len(self._pending(session, carrier)), 1)
        self.assertEqual(self._internal(carrier), [])
        self.assertEqual(json.dumps(self._child_requests(session, carrier)),
                         frozen)
        child_round.set()
        await self._eventually(
            lambda: carrier.conversation.get("status") != "working")
        # 目标后续边界同样被拒:消息不进入历史;成功终态把这条本 turn 已不可
        # 投递的 entry 同批落 discarded,不留成永久 pending
        self.assertEqual(self._internal(carrier), [])
        self.assertEqual([item["delivery"]
                          for item in self._records(session, "inbox:").values()],
                         ["discarded"])

    def _child_requests(self, session, carrier):
        """The frozen requests of one child conversation, in commit order."""
        return [record for record in self._records(session, "request:").values()
                if record.get("historySource", {}).get("conversationKey")
                == carrier.key]

    async def test_a_relayed_message_keeps_its_sources_for_the_next_send(self):
        release_child = asyncio.Event()
        child_round = asyncio.Event()
        grandchild_done = asyncio.Event()
        parent = Lane([create_call("a"), query_call(),
                       (release_child, message_call("send", "relay me")),
                       text_result("done")])
        child = Lane([(child_round, create_call("g", target="deep")),
                      relay_and_revoke(self.authority, "doc:a"),
                      END])
        grandchild = Lane([(grandchild_done, END)])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child,
                                               GRANDCHILD_MARKER: grandchild}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: child.streams >= 1)
        release_child.set()
        await self._eventually(lambda: self._records(session, "inbox:"))
        self.assertEqual(
            next(iter(self._records(session, "inbox:").values()))["sources"],
            ["doc:a"])
        child_round.set()
        await self._eventually(lambda: self._call_error(session,
                                                        "conversation_message"))
        relayed = self._call_error(session, "conversation_message")
        # 孙级对转述来源无 read:再转述被拒,来源没有被发送方的当前集合洗掉
        self.assertEqual(relayed["code"], "conversation-forbidden")
        self.assertEqual(relayed["details"]["constraint"], "material-read")
        self.assertEqual(len(self._records(session, "inbox:")), 1)
        # 转述来源继续进入该对话后续请求的来源集合,不被发送方当前集合替换
        child_carrier = self._carrier(session)
        self.assertIn(["doc:a"],
                      [record.get("sources")
                       for record in self._child_requests(session, child_carrier)])
        grandchild_done.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})

    def _call_error(self, session, name):
        """The first persisted error of one coordination call, if any."""
        for record in self._records(session, "call:").values():
            if record.get("name") == name and record.get("error"):
                return record["error"]
        return None

    async def test_a_cancelled_child_never_reaches_its_completion_gate(self):
        gate_checks = []
        child_parked = asyncio.Event()
        parent = Lane([create_call("a"),
                       (child_parked, cancel_child()),
                       text_result("done")])
        child = Lane([query_call(), send_to_parent("relay me"),
                      (asyncio.Event(), END)])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        self.authority.deny("doc:a")
        original = message.completion_pending

        def spy(session_, carrier_, turn_id):
            gate_checks.append(carrier_.conversation["key"])
            return original(session_, carrier_, turn_id)

        with mock.patch.object(message, "completion_pending", side_effect=spy):
            child_parked.set()
            # 接收方是父级:它已不可能读取该消息,成功候选放弃
            self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                             {"status": "failed",
                              "code": "conversation-forbidden"})
        # 取消优先:被取消的 child 自己的完成门不做来源检查
        self.assertNotIn(self._carrier(session).key, gate_checks)
        self.assertEqual([record["status"] for record in
                          self._records(session, "conversation:child:").values()],
                         ["cancelled"])
        self.assertEqual([item["delivery"]
                          for item in self._records(session, "inbox:").values()],
                         ["discarded"])

    async def test_a_refused_message_fails_the_receiving_turn(self):
        gate = asyncio.Event()
        parent = Lane([create_call("a"), (gate, MAIN_DONE), *([MAIN_DONE] * 6)])
        child = Lane([query_call(), send_to_parent("relay me"), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        # 接纳后撤权:拒绝沿既有失败路径落地,成功终态不丢弃已接纳消息
        self.authority.deny("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "conversation-forbidden"})
        self.assertEqual([item["delivery"]
                          for item in self._records(session, "inbox:").values()],
                         ["discarded"])
        self.assertFalse(any(INTERNAL in str(entry.get("content", ""))
                             for entry in session._history()))
        self.assertEqual([record["status"] for record in
                          self._records(session, "conversation:child:").values()],
                         ["completed"])

    async def test_a_readable_message_still_defers_the_receiving_turn(self):
        gate = asyncio.Event()
        parent = Lane([create_call("a"), (gate, MAIN_DONE), MAIN_DONE])
        child = Lane([query_call(), send_to_parent("focus"), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        self.assertEqual(next(iter(self._records(session, "inbox:").values()))
                         ["delivery"], "pending")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "ok"})
        # 可消费的消息仍推迟完成:它进入接收方历史后才收尾
        self.assertEqual(next(iter(self._records(session, "inbox:").values()))
                         ["delivery"], "consumed")
        internal = [entry for entry in session._history()
                    if INTERNAL in str(entry.get("content", ""))]
        self.assertEqual(len(internal), 1)
        self.assertEqual(internal[0]["sources"], ["doc:a"])

    async def test_an_unavailable_read_blocks_the_receiving_turn(self):
        gate = asyncio.Event()
        parent = Lane([create_call("a"), (gate, MAIN_DONE), *([MAIN_DONE] * 6)])
        child = Lane([query_call(), send_to_parent("relay me"), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: self._records(session, "inbox:"))
        # 授权不明不是拒绝:不消费、不谎报成功,消息留待获准恢复
        self.authority.lose("doc:a")
        gate.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        self.assertEqual([item["delivery"]
                          for item in self._records(session, "inbox:").values()],
                         ["pending"])
        self.assertFalse(any(INTERNAL in str(entry.get("content", ""))
                             for entry in session._history()))

    async def test_the_entry_and_the_accepted_receipt_share_one_batch(self):
        session_id = str(uuid4())
        parked = asyncio.Event()
        parent = Lane([create_call("a"), query_call(),
                       (parked, message_call("send", "focus")),
                       text_result("done")])
        child = Lane([(asyncio.Event(), END), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}),
                               session_id=session_id)
        await session.submit(request_id="r1", content="go")
        await self._eventually(lambda: child.streams >= 1)
        parked.set()
        await self._eventually(lambda: self._records(session, "inbox:"))
        # 收件事实与 accepted 回执同一 journal 批次
        identifier, entry = next(iter(self._records(session, "inbox:").items()))
        row = next(row for row in self._journal(session)
                   if any(change["id"] == identifier for change in row["changes"]))
        committed = [change["id"] for change in row["changes"]]
        self.assertTrue(any(identifier.startswith("call:") for identifier in committed))
        self.assertTrue(any(identifier.startswith("message:") for identifier in committed))
        await self.server.close()
        self.server = None
        # 冷开从已提交记录读回同一来源集合与发送方
        reopened = self._create(FakeProtocol(), session_id=session_id)
        restored = next(iter(self._records(reopened, "inbox:").values()))
        self.assertEqual(restored["sources"], entry["sources"])
        self.assertEqual(restored["senderConversationId"],
                         entry["senderConversationId"])
        self.assertEqual(restored["delivery"], "pending")

    async def test_ask_keeps_its_existing_behaviour(self):
        parent = Lane([create_call("a", material="source material"),
                       tool_result(("conversation_observe", '{"wait": true}')),
                       message_call("ask", "what did you find"),
                       text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "nested"}')),
                      text_result("the answer is nested")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(self._receipt(session, "conversation_message"),
                         {"answer": "the answer is nested"})
        ask_request = next(request for request in protocol.requests
                           if any("Answer this inquiry" in message.get("content", "")
                                  for message in request["payload"]["messages"]))
        self.assertNotIn("tools", ask_request["payload"])
        self.assertEqual([entry["role"] for entry in ask_request["payload"]["messages"]],
                         ["system", "user", "assistant", "tool", "system", "user"])
        # 没有选定 skill、也没有转述来源:ask 请求不凭空多出 sources
        self.assertNotIn("sources", ask_request["payload"])

    async def test_a_send_freezes_every_receipt_the_sender_committed(self):
        parent = Lane([create_call("a"), query_call(), text_result("done")])
        child = Lane([query_call(), END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        # 冻结规则不按 turn 过滤:input 记录里的 turn 身份不界定“已接触”,
        # 发送方自己已提交的工具回执才是当前上下文
        for sender in (session, self._carrier(session)):
            self.assertEqual(
                message.sent_sources(session, sender, {"turnId": "another-turn"}),
                ["doc:a"])

    async def test_a_child_freezes_the_sources_its_own_turn_touched(self):
        parent = Lane([create_call("a"), text_result("done")])
        child = Lane([query_call(), create_call("g", target="deep"),
                      relay_and_revoke(self.authority, "doc:a", once=True),
                      END])
        grandchild = Lane([END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child,
                                               GRANDCHILD_MARKER: grandchild}))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        # child 作为发送方:来源取它自己已提交的工具回执(不按 input 记录的
        # turn 过滤);孙级无该来源读权 → 拒绝且零收件
        refused = self._call_error(session, "conversation_message")
        self.assertEqual(refused["code"], "conversation-forbidden")
        self.assertEqual(refused["details"]["constraint"], "material-read")
        self.assertEqual(self._records(session, "inbox:"), {})
        self.assertEqual([record["status"] for record in
                          self._records(session, "conversation:child:").values()],
                         ["completed", "completed"])

    async def test_a_revoked_source_stops_the_next_model_dispatch(self):
        parent = Lane([create_call("a"), query_call(),
                       message_call("send", "focus"), text_result("done")])
        child = Lane([END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        # 接纳与消费各检查一次;其后的模型派发必须再检查并拒绝
        self.authority.deny_after(2, "doc:a")
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        carrier = self._carrier(session)
        # 消息已在撤权前消费,但派发前的当前授权拒绝:provider 零调用
        self.assertEqual(next(iter(self._records(session, "inbox:").values()))
                         ["delivery"], "consumed")
        self.assertEqual(len(self._internal(carrier)), 1)
        self.assertEqual(child.streams, 0)
        record = self._records(session, "conversation:child:")[carrier.key]
        self.assertEqual((record["status"], record["code"]),
                         ("failed", "forbidden"))
        # 已冻结请求保留原来源,拒绝不改写它
        self.assertEqual([request.get("sources")
                          for request in self._child_requests(session, carrier)],
                         [["doc:a"]])

    async def test_a_selected_skill_is_checked_and_attached_at_dispatch(self):
        skills = Path(self._temp.name) / "skills"
        write_skill(skills, "doc", SKILL_BODY)
        protocol = FakeProtocol(text="answer")
        session = self._create(protocol,
                               configuration={"knowledge": {"directory": str(skills)}})
        session.configure({"knowledge": ["doc"]},
                          branch_id=session.configuration()["branchId"])
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "answer"})
        # 接纳与派发各检查一次;派发检查的是这份请求的来源集合
        self.assertEqual([access["sources"]
                          for access in self.authority.source_reads()],
                         [["skill:doc"], ["skill:doc"]])
        frozen = next(request for request in
                      self._records(session, "request:").values()
                      if request.get("purpose") == "answer")
        self.assertEqual(frozen["sources"], ["skill:doc"])
        self.assertNotIn(SKILL_BODY, json.dumps(frozen))
        self.assertIn(SKILL_BODY,
                      json.dumps(protocol.requests[-1]["payload"]["messages"],
                                 ensure_ascii=False))

    async def test_an_empty_source_set_asks_the_host_nothing(self):
        parent = Lane([create_call("a"), message_call("send", "focus"),
                       text_result("done")])
        child = Lane([END])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}),
                               tools=False)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertTrue(self._receipt(session, "conversation_message")["accepted"])
        self.assertEqual(next(iter(self._records(session, "inbox:").values()))["sources"],
                         [])
        # 空来源不发出按来源的 read 询问——接纳、消费与派发都不(仍然保留
        # 发送方原有的 read 检查)
        self.assertEqual(self.authority.source_reads(), [])
        self.assertTrue(any(access.get("action") == "read"
                            and "sources" not in access
                            for access in self.authority.seen))


if __name__ == "__main__":
    unittest.main()
