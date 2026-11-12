"""Frozen source fallback and the final dispatch window (sol review A/D).

A send freezes the material its sender already touched. Records written before
a call saved its own `sources` fall back to the declarations frozen in the
journal's session record, never to the deployment's current tool face: a
refresh that removes a definition must not narrow the sources of a receipt
already in history. A legacy ask has no saved target closure of its own, so
the target material is reconstructed from the fixed request it froze.

Every send point also has one last window after its final host callback and
before the provider is called. A generation sample rechecks its frozen source
set under the registered attempt; an ask rechecks the frozen target History
and its own request sources; a direct workflow/loop request settles the
attempt it already registered before a stop, deadline or refusal propagates.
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
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_tool)
from solaris_agent.core.conversation.delegation import message
from solaris_agent.core.execution.workflow import context as workflow_context
from solaris_agent.records.read_sources import tool_sources

from .fakes import PROVIDER, PRINCIPAL
from .test_delegation import (CHILD_MARKER, CONVERSATION_ID, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child, text_result, tool_result)
from .test_send_material_sources import Authority, query_call

PARENT_MARKER = "Chat briefly."
DEEP_MARKER = "Take the deep path."
END = tool_result(("end", '{"answer": "ok"}'))
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
DELEGATION = {"maxGeneration": 3, "maxChildren": 8,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA},
                          "deep": {"model": "prov/text",
                                   "instructions": DEEP_MARKER,
                                   "end": END_SCHEMA}}}
SKILL_BODY = "SKILLBODY_SOURCE_WINDOW_0f4c"
USAGE = {"input": 13, "output": 5}


def private_query_tool():
    """One read tool whose material is private to its reader."""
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


def parked_send(content, ready):
    """A scripted send to the newest child that parks until released."""
    def build(request):
        ready.set()
        return message_call("send", content)(request)
    return build


def parked_first_send(content, ready):
    """A parked send to the first created child, not the newest one."""
    def build(request):
        ready.set()
        return send_to_first_child(content)(request)
    return build


def strip_sources(records, predicate):
    """One records copy whose matching call records predate the sources field."""
    return {key: ({name: item for name, item in value.items() if name != "sources"}
                  if key.startswith("call:") and isinstance(value, dict)
                  and predicate(value) else value)
            for key, value in records.items()}


class UsageProtocol:
    """Protocol double reporting one usage snapshot, then a scripted result."""

    def __init__(self, results):
        self.calls = 0
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        yield {"type": "usage", "usage": dict(USAGE)}
        yield dict(self._results.pop(0))


class UsageRouter(RouterProtocol):
    """Conversation router that reports one usage snapshot before each result."""

    def stream(self, request):
        return self._usage(super().stream(request))

    async def _usage(self, stream):
        yield {"type": "usage", "usage": dict(USAGE)}
        async for event in stream:
            yield event


class WindowCase(unittest.IsolatedAsyncioTestCase):
    """Shared server/session helpers for the dispatch-window scenarios."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-source-window-")
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def server(self, channel, protocol, *, authorize, credential=None,
               registered=None):
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(uuid4()), channels=[channel],
            providers=[PROVIDER], authorize=authorize,
            resolve_credential=credential
            if credential is not None else
            (lambda _principal, _reference: "secret"),
            protocol=protocol, registered_tools=registered)
        self.servers.append(server)
        return server

    @staticmethod
    def open(server, channel, session_id=None):
        return server.create_session(channel=channel.name,
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    @staticmethod
    def attempts(session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("attempt:")}

    @staticmethod
    def requests(session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("request:")}

    @staticmethod
    def call_error(session, name):
        for value in session._journal.records.values():
            if (isinstance(value, dict) and value.get("callRef")
                    and value.get("name") == name and value.get("error")):
                return value["error"]
        return None

    @staticmethod
    def changes(session, prefix):
        """Every committed version of one prefix, in commit order."""
        return [change for line in
                session._journal.path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]
                if change["id"].startswith(prefix)]

    @staticmethod
    async def eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    def interactive(self, tools=("query",)):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=list(tools),
            delegation=DELEGATION)


class FrozenSourceFallbackTests(WindowCase):
    """A legacy call keeps the tool sources frozen with the session record."""

    async def test_a_legacy_call_keeps_the_frozen_tool_sources(self):
        """A removed definition cannot narrow a receipt the sender committed."""
        child_gate, send_gate, send_ready = (asyncio.Event(), asyncio.Event(),
                                             asyncio.Event())
        self.authority = Authority()
        self.authority.deny("doc:private")
        parent = Lane([create_call("a"), query_call(),
                       (send_gate, parked_send("relay", send_ready)),
                       text_result("done")])
        child = Lane([(child_gate, END)])
        channel = self.interactive()
        session = self.open(self.server(
            channel, RouterProtocol({PARENT_MARKER: parent,
                                     CHILD_MARKER: child}),
            authorize=self.authority,
            registered=[private_query_tool()]), channel)
        submission = await session.submit(request_id="r1", content="go")
        await self.eventually(send_ready.is_set)
        # 旧记录:该已提交调用的 call 记录还没有自己的 sources 字段
        query = next(value for key, value in session._journal.records.items()
                     if key.startswith("call:") and value.get("name") == "query"
                     and value.get("status") == "succeeded")
        session._append([{"id": "call:" + query["callRef"],
                         "value": {name: item for name, item in query.items()
                                   if name != "sources"}}])
        self.assertNotIn("sources",
                         session._journal.records["call:" + query["callRef"]])
        # 工具定义已从当前注册面移除:冻结来源仍按 session 记录解析
        with mock.patch.object(session, "_definitions", return_value=[]):
            send_gate.set()
            await self.eventually(
                lambda: self.call_error(session, "conversation_message"))
        refused = self.call_error(session, "conversation_message")
        self.assertEqual(refused["code"], "conversation-forbidden")
        self.assertEqual(refused["details"]["constraint"], "material-read")
        self.assertFalse(any(key.startswith("inbox:")
                             for key in session._journal.records))
        # 接收方的来源检查确实看到了冻结的 doc:private,不是空集合
        self.assertTrue(any(access.get("sources") == ["doc:private"]
                            for access in self.authority.seen))
        child_gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})

    async def test_a_legacy_read_artifact_receipt_keeps_the_producer_sources(self):
        """The producer's declaration survives the removal of its definition."""
        blob = "x" * 9000
        serialized = json.dumps({"blob": blob}, ensure_ascii=False,
                                separators=(",", ":")).encode()
        reference = hashlib.sha256(serialized).hexdigest()
        read_arguments = json.dumps({"artifactRef": reference, "offset": 0,
                                     "limit": 4})
        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        child = Lane([query_call(),
                      tool_result(("read_artifact", read_arguments)), END])
        channel = self.interactive()
        session = self.open(self.server(
            channel, RouterProtocol({PARENT_MARKER: parent,
                                     CHILD_MARKER: child}),
            authorize=lambda _access: True,
            registered=[big_query_tool(blob)]), channel)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        carrier = next(iter(session._children.values()))
        view = session._history_snapshot()
        messages = session._history_messages(view, carrier.conversation["key"])
        receipt = next(entry for entry in messages
                       if entry.get("role") == "tool"
                       and entry.get("name") == "read_artifact")
        legacy = replace(view, records=strip_sources(
            view.records,
            lambda call: call.get("name") in ("read_artifact", "query")))
        with mock.patch.object(session, "_definitions", return_value=[]):
            self.assertEqual(
                message._receipt_sources(session, receipt, messages,
                                         legacy.records), ["doc:a"])

    async def test_a_legacy_ask_keeps_the_target_material_closure(self):
        """An ask call without sources still relays what its target read."""
        reader_gate, send_gate, send_ready = (asyncio.Event(), asyncio.Event(),
                                              asyncio.Event())
        self.authority = Authority()
        self.authority.deny("doc:private")
        parent = Lane([create_deep("reader"), create_call("a"),
                       observe_child(), message_call("ask", "what did you find?"),
                       (send_gate, parked_first_send("relay it on", send_ready)),
                       text_result("done")])
        child = Lane([query_call(), END,
                      text_result("the child found the record")])
        reader = Lane([(reader_gate, END)])
        channel = self.interactive()
        session = self.open(self.server(
            channel, RouterProtocol({PARENT_MARKER: parent,
                                     CHILD_MARKER: child,
                                     DEEP_MARKER: reader}),
            authorize=self.authority,
            registered=[private_query_tool()]), channel)
        submission = await session.submit(request_id="r1", content="go")
        await self.eventually(send_ready.is_set)
        ask = next(value for key, value in session._journal.records.items()
                   if key.startswith("call:") and value.get("name") == "conversation_message"
                   and value.get("status") == "succeeded")
        request = next(value for value in self.requests(session).values()
                       if value.get("purpose") == "ask")
        self.assertEqual(request["historySource"]["untilCommit"],
                         request["historyUntilCommit"])
        # 旧记录:ask call 没有保存自己的 sources,request 也没有发送方来源
        self.assertNotIn("sources", request)
        session._append([{"id": "call:" + ask["callRef"],
                         "value": {name: item for name, item in ask.items()
                                   if name != "sources"}}])
        self.assertNotIn("sources",
                         session._journal.records["call:" + ask["callRef"]])
        # 目标 History 的 query 回执按冻结 toolSources 解析出 doc:private;
        # 接收方无读权,空集合不会再放行
        send_gate.set()
        await self.eventually(
            lambda: self.call_error(session, "conversation_message"))
        refused = self.call_error(session, "conversation_message")
        self.assertEqual(refused["code"], "conversation-forbidden")
        self.assertEqual(refused["details"]["constraint"], "material-read")
        self.assertFalse(any(key.startswith("inbox:")
                             for key in session._journal.records))
        reader_gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})


class GenerationWindowTests(WindowCase):
    """The generation sample rechecks its sources under the registered attempt."""

    def skills(self):
        root = Path(self.temp.name) / "skills"
        directory = root / "doc"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "SKILL.md").write_text(SKILL_BODY, encoding="utf-8")
        return root

    def channel(self):
        return define_generation_channel(
            name="gen", version="1", model="prov/text",
            instructions="Answer briefly.",
            configuration={"knowledge": {"directory": str(self.skills())}})

    @staticmethod
    def select_skill(session):
        branch = session.configuration().get("branchId")
        session.configure({"knowledge": ["doc"]},
                          branch_id=branch if isinstance(branch, str) else None)

    async def test_a_revoked_source_after_the_last_execute_check_never_sends(self):
        for verdict, expected in ((False, {"status": "failed", "code": "forbidden"}),
                                  (None, {"status": "blocked",
                                          "code": "authorization-unavailable"})):
            with self.subTest(decision=verdict):
                state = {"session": None}
                refused = {"armed": False}

                def authorize(access):
                    if (access.get("action") == "execute"
                            and any(value.get("status") == "pending"
                                    for key, value in state["session"]
                                    ._journal.records.items()
                                    if key.startswith("attempt:"))):
                        # 最后一次宿主 execute 回调:撤掉 skill 读取权但返回 allow
                        refused["armed"] = True
                    if (refused["armed"] and access.get("action") == "read"
                            and "tool" not in access and access.get("sources")):
                        return verdict
                    return True

                protocol = UsageProtocol([text_result("never")])
                channel = self.channel()
                session = self.open(self.server(channel, protocol,
                                                authorize=authorize), channel)
                state["session"] = session
                self.select_skill(session)
                submission = await session.submit(request_id="r1", content="q")
                self.assertEqual(await submission.wait(), expected)
                # provider 零调用:skill 正文没有越过最后一道来源复核
                self.assertEqual(protocol.calls, 0)
                versions = [change["value"] for change in
                            self.changes(session, "attempt:")]
                self.assertEqual([value["status"] for value in versions],
                                 ["pending", "failed"])
                self.assertEqual(versions[-1]["error"], {"code": expected["code"]})
                self.assertNotIn("usage", versions[-1])
                self.assertEqual(versions[-1]["number"], versions[0]["number"])
                self.assertEqual(versions[-1]["startedAt"],
                                 versions[0]["startedAt"])

    async def test_an_allowed_generation_keeps_its_usage(self):
        protocol = UsageProtocol([text_result("answer")])
        channel = self.channel()
        session = self.open(self.server(channel, protocol,
                                        authorize=lambda _access: True), channel)
        self.select_skill(session)
        self.assertEqual(await (await session.submit(
            request_id="r1", content="q")).wait(),
            {"status": "completed", "output": "answer"})
        self.assertEqual(protocol.calls, 1)
        [attempt] = self.attempts(session).values()
        self.assertEqual((attempt["number"], attempt["status"],
                          attempt.get("usage")), (1, "succeeded", USAGE))
        self.assertFalse(any(value.get("status") == "pending"
                             for value in self.attempts(session).values()))


class AskWindowTests(WindowCase):
    """The ask rechecks the frozen target History after its last callbacks."""

    def channel(self):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=["query"],
            delegation=DELEGATION)

    async def run_ask(self, verdict):
        gate = {"armed": False, "fired": False}
        state = {"session": None}

        def authorize(access):
            if gate["armed"]:
                # 凭证回调之后的下一次宿主读取就是 ask 对冻结目标 History
                # 的 recheck:只拒绝这一次,不让后续轮次继承同一撤销
                gate["armed"] = False
                gate["fired"] = True
                return verdict
            return True

        def credential(_principal, _reference):
            # ask 请求已冻结、凭证回调就是它的最后一个宿主回调
            if not gate["fired"] and any(
                    key.startswith("request:") and value.get("purpose") == "ask"
                    for key, value in state["session"]._journal.records.items()):
                gate["armed"] = True
            return "secret"

        parent = Lane([create_call("a"), observe_child(),
                       message_call("ask", "status?"), text_result("done")])
        child = Lane([query_call(), END,
                      text_result("the child found the record")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = self.channel()
        session = self.open(self.server(channel, protocol, authorize=authorize,
                                        credential=credential,
                                        registered=[private_query_tool()]),
                            channel)
        state["session"] = session
        result = await (await session.submit(request_id="r1",
                                             content="go")).wait()
        return session, protocol, result

    async def test_a_revoked_target_material_stops_the_ask_before_send(self):
        session, protocol, result = await self.run_ask(False)
        # ask 的来源复核在登记 attempt 之前:provider 没有 ask 调用,零花费
        self.assertEqual(result, {"status": "completed", "output": "done"})
        self.assertFalse(any(
            any(item.get("content") == message.ASK_INSTRUCTION
                for item in request["payload"]["messages"])
            for request in protocol.requests))
        refused = self.call_error(session, "conversation_message")
        self.assertEqual(refused["code"], "forbidden")
        [ref] = [key for key, value in self.requests(session).items()
                 if value.get("purpose") == "ask"]
        self.assertFalse(any(key.startswith("attempt:" + ref[8:] + ":")
                             for key in self.attempts(session)))
        self.assertFalse(any(value.get("status") == "pending"
                             for value in self.attempts(session).values()))

    async def test_an_unconfirmed_target_material_blocks_the_ask(self):
        session, protocol, result = await self.run_ask(None)
        self.assertEqual(result, {"status": "blocked",
                                  "code": "authorization-unavailable"})
        self.assertFalse(any(
            any(item.get("content") == message.ASK_INSTRUCTION
                for item in request["payload"]["messages"])
            for request in protocol.requests))
        [ref] = [key for key, value in self.requests(session).items()
                 if value.get("purpose") == "ask"]
        self.assertFalse(any(key.startswith("attempt:" + ref[8:] + ":")
                             for key in self.attempts(session)))
        self.assertFalse(any(value.get("status") == "pending"
                             for value in self.attempts(session).values()))

    async def test_an_allowed_ask_registers_one_attempt(self):
        parent = Lane([create_call("a"), observe_child(),
                       message_call("ask", "status?"), text_result("done")])
        child = Lane([query_call(), END,
                      text_result("the child found the record")])
        protocol = UsageRouter({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = self.channel()
        session = self.open(self.server(channel, protocol,
                                        authorize=lambda _access: True,
                                        registered=[private_query_tool()]),
                            channel)
        self.assertEqual(await (await session.submit(
            request_id="r1", content="go")).wait(),
            {"status": "completed", "output": "done"})
        [ref] = [key for key, value in self.requests(session).items()
                 if value.get("purpose") == "ask"]
        [attempt] = [value for key, value in self.attempts(session).items()
                     if key.startswith("attempt:" + ref[8:] + ":")]
        # 未撤权的 ask 正常登记并保留观察到的 usage
        self.assertEqual((attempt["number"], attempt["status"],
                          attempt.get("usage")), (1, "succeeded", USAGE))
        self.assertFalse(any(value.get("status") == "pending"
                             for value in self.attempts(session).values()))


class DirectRequestWindowTests(WindowCase):
    """A direct workflow/loop request settles the attempt it registered."""

    def channel(self, advance, *, limits=None):
        return define_loop_channel(
            name="tick", version="1", interval_ms=3600000,
            execute={"configurations": {"probe": {"model": "prov/text",
                                                  "instructions": "Probe."}}},
            initial=lambda _content: {}, advance=advance, limits=limits)

    async def test_a_deadline_before_send_settles_the_registered_attempt(self):
        async def advance(_checkpoint, context):
            context.finish(await context.request("phase", "probe", "material"))

        def expired(_value):
            """The deadline wins only after the attempt was registered."""
            return any(value.get("status") == "pending"
                       for key, value in session._journal.records.items()
                       if key.startswith("attempt:"))

        protocol = UsageProtocol([])
        channel = self.channel(advance, limits={"timeoutMs": 60000})
        session = self.open(self.server(channel, protocol,
                                        authorize=lambda _access: True),
                            channel)
        with mock.patch.object(workflow_context, "expired", side_effect=expired):
            submission = await session.submit(request_id="r1", content="q")
            self.assertEqual(await submission.wait(),
                             {"status": "failed", "code": "deadline"})
        # 期限在登记后、发送前到期:attempt 先按原身份收尾,provider 零调用
        self.assertEqual(protocol.calls, 0)
        versions = [change["value"] for change in
                    self.changes(session, "attempt:")]
        self.assertEqual([value["status"] for value in versions],
                         ["pending", "failed"])
        self.assertEqual(versions[-1]["error"], {"code": "deadline"})
        self.assertEqual(versions[-1]["number"], versions[0]["number"])
        self.assertFalse(any(value.get("status") == "pending"
                             for value in self.attempts(session).values()))

    async def test_an_allowed_direct_request_keeps_usage(self):
        async def advance(_checkpoint, context):
            context.finish(await context.request("phase", "probe", "material"))

        protocol = UsageProtocol([text_result("direct")])
        channel = self.channel(advance)
        session = self.open(self.server(channel, protocol,
                                        authorize=lambda _access: True),
                            channel)
        self.assertEqual(await (await session.submit(
            request_id="r1", content="q")).wait(),
            {"status": "completed", "output": "direct"})
        self.assertEqual(protocol.calls, 1)
        [attempt] = self.attempts(session).values()
        self.assertEqual((attempt["number"], attempt["status"],
                          attempt.get("usage")), (1, "succeeded", USAGE))
        self.assertFalse(any(value.get("status") == "pending"
                             for value in self.attempts(session).values()))


class FrozenDeclarationTests(unittest.TestCase):
    """The fallback reads the frozen session map, never the live tool face."""

    def test_a_missing_map_is_authorization_unavailable_and_absent_is_empty(self):
        records = {"session": {"toolSources": {"query": ["doc:a"],
                                               "end": []}}}
        self.assertEqual(tool_sources(records, "query"), ["doc:a"])
        self.assertEqual(tool_sources(records, "end"), [])
        self.assertIsNone(tool_sources(records, "unknown"))
        with self.assertRaises(ServiceError) as raised:
            tool_sources({"session": {"sessionId": "s"}}, "query")
        self.assertEqual(raised.exception.code, "authorization-unavailable")
        with self.assertRaises(ServiceError) as raised:
            tool_sources({}, "query")
        self.assertEqual(raised.exception.code, "corrupt-session")
        with self.assertRaises(ServiceError) as raised:
            tool_sources({"session": {"toolSources": {"query": ["doc:a",
                                                                "doc:a"]}}},
                         "query")
        self.assertEqual(raised.exception.code, "corrupt-session")


if __name__ == "__main__":
    unittest.main()
