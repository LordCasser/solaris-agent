"""Delegation tests (F7): create/observe wait, ask/send, cycles, bounds, recovery."""

import asyncio
import json
import re
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel

from .fakes import PROVIDER, PRINCIPAL

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": "Probe deeply.",
                                    "end": END_SCHEMA}}}
PARENT_MARKER = "Chat briefly."
CHILD_MARKER = "Probe deeply."
CONVERSATION_ID = re.compile(r'"conversationId": "([0-9a-f-]{36})"')
PARENT_ID = re.compile(r"parent conversation ID is ([0-9a-f-]{36})")


async def _until(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(0)


def text_result(text):
    """One plain completion result event."""
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(*calls):
    """One tool-call result event; each call is a (name, raw-arguments) pair."""
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": f"call_{index}", "name": name, "arguments": arguments}
                          for index, (name, arguments) in enumerate(calls)]}


def create_call(key, target="probe", material="find it"):
    return tool_result(("conversation_create",
                        json.dumps({"key": key, "target": target,
                                    "material": material})))


def _last_created_id(request):
    """The newest child id from the caller's own committed create receipts."""
    found = None
    for message in request["payload"]["messages"]:
        if message.get("role") == "tool":
            match = CONVERSATION_ID.search(message.get("content", ""))
            if match is not None:
                found = match.group(1)
    assert found is not None, "no create receipt in the caller history"
    return found


def observe_child(wait=True):
    """A scripted observe call on the newest created child."""
    def build(request):
        return tool_result(("conversation_observe",
                            json.dumps({"conversationIds": [_last_created_id(request)],
                                        "wait": wait})))
    return build


def observe_parent():
    """A scripted observe(wait) call on the caller's own parent conversation."""
    def build(request):
        parent = PARENT_ID.search(request["payload"]["messages"][0]["content"]).group(1)
        return tool_result(("conversation_observe",
                            json.dumps({"conversationIds": [parent], "wait": True})))
    return build


def message_call(mode, content):
    """A scripted ask/send call on the newest created child."""
    def build(request):
        return tool_result(("conversation_message",
                            json.dumps({"mode": mode,
                                        "conversationId": _last_created_id(request),
                                        "content": content})))
    return build


def cancel_child():
    """A scripted cancel call on the newest created child."""
    def build(request):
        return tool_result(("conversation_cancel",
                            json.dumps({"conversationId": _last_created_id(request)})))
    return build


class Lane:
    """One conversation's scripted stream lane with optional per-result gates."""

    def __init__(self, results):
        self.results = list(results)
        self.streams = 0

    def stream(self, request):
        self.streams += 1
        item = self.results.pop(0)
        gate, result = item if isinstance(item, tuple) else (None, item)
        if callable(result):
            result = result(request)
        return self._stream(gate, result)

    async def _stream(self, gate, result):
        if gate is not None:
            await gate.wait()
        yield dict(result)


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


class DelegationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-delegation-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, delegation=DELEGATION, session_id=None, *, limits=None, configuration=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=delegation, limits=limits, configuration=configuration)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="chat",
                                          session_id=session_id or str(uuid4()),
                                          principal=PRINCIPAL)

    def _journal(self, session):
        """The committed journal rows of one session."""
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

    def _seq_of(self, session, identifier, status):
        """The journal seq of the row committing one record's terminal."""
        for row in self._journal(session):
            for change in row["changes"]:
                if change["id"] == identifier and change["value"].get("status") == status:
                    return row["seq"]
        raise AssertionError(f"no {status} commit for {identifier}")

    def _receipt(self, session, name):
        """One committed tool message receipt of the main conversation."""
        page = session.messages(limit=200)
        return next(json.loads(message["content"]) for message in page["messages"]
                    if message.get("role") == "tool" and message.get("name") == name)

    async def test_observe_wait_returns_when_the_child_completes(self):
        parent = Lane([create_call("a"),
                       tool_result(("conversation_observe", '{"wait": true}')),
                       text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "found"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        # 创建回执:身份、代数、wait 参数;观察回执:有界摘要与 completed 原因
        created = self._receipt(session, "conversation_create")
        self.assertEqual(created["generation"], 1)
        self.assertEqual(created["status"], "working")
        self.assertEqual(created["wait"], {"conversationIds": [created["conversationId"]],
                                           "wait": True})
        observed = self._receipt(session, "conversation_observe")
        self.assertEqual(observed["reason"], "completed")
        self.assertEqual(observed["items"][0]["conversationId"],
                         created["conversationId"])
        self.assertEqual(observed["items"][0]["status"], "completed")
        self.assertEqual(observed["items"][0]["generation"], 1)
        # 子对话完成于 end 候选,记录与创建批同 journal 原子提交
        children = self._records(session, "conversation:child:")
        self.assertEqual(list(children), [f"conversation:child:"
                                          f"{self._parent_turn(session)}:a"])
        record = children[f"conversation:child:{self._parent_turn(session)}:a"]
        self.assertEqual((record["status"], record["candidate"]),
                         ("completed", {"answer": "found"}))
        create_row = next(row for row in self._journal(session)
                          if any(change["id"] == record["key"]
                                 for change in row["changes"]))
        create_ids = {change["id"] for change in create_row["changes"]}
        self.assertIn("turn:" + record["turnId"], create_ids)
        self.assertTrue(any(identifier.startswith("call:") for identifier in create_ids))
        self.assertTrue(any(identifier.startswith("message:") for identifier in create_ids))
        # 主对话请求注入四个委派系统工具
        names = [spec["name"] for spec in protocol.requests[0]["payload"]["tools"]]
        self.assertEqual(names, ["conversation_create", "conversation_observe",
                                 "conversation_cancel", "conversation_message",
                                 "read_artifact"])

    def _parent_turn(self, session):
        turns = self._records(session, "turn:")
        return next(value["turnId"] for value in turns.values()
                    if value["requestId"] == "r1")

    async def test_mutual_wait_reports_wait_deadlock_without_crashing(self):
        parent = Lane([create_call("a"),
                       tool_result(("conversation_observe", '{"wait": true}')),
                       text_result("done")])
        child = Lane([observe_parent(),
                      tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        calls = self._records(session, "call:")
        blocked = next(call for call in calls.values()
                       if call["name"] == "conversation_observe"
                       and call["status"] == "failed"
                       and call.get("error", {}).get("code") == "wait-deadlock")
        self.assertEqual(blocked["error"]["details"]["constraint"], "wait-cycle")
        child_id = self._receipt(session, "conversation_create")["conversationId"]
        self.assertEqual(blocked["error"]["details"]["conversationId"], child_id)
        self.assertEqual(blocked["error"]["details"]["targetConversationId"],
                         session.conversation["conversationId"])
        children = self._records(session, "conversation:child:")
        self.assertEqual([record["status"] for record in children.values()],
                         ["completed"])

    async def test_ask_answers_from_the_target_closed_snapshot(self):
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
        ask = self._receipt(session, "conversation_message")
        self.assertEqual(ask, {"answer": "the answer is nested"})
        # ask 请求:目标闭合快照 + 固定指令 + 问题,无工具定义
        ask_request = next(request for request in protocol.requests
                           if any("Answer this inquiry" in message.get("content", "")
                                  for message in request["payload"]["messages"]))
        payload = ask_request["payload"]
        self.assertNotIn("tools", payload)
        roles = [message["role"] for message in payload["messages"]]
        self.assertEqual(roles, ["system", "user", "assistant", "tool", "system",
                                 "user"])
        self.assertEqual(payload["messages"][1]["content"], "source material")
        self.assertEqual(payload["messages"][-1]["content"], "what did you find")

    async def test_send_material_is_consumed_at_the_next_boundary(self):
        parent = Lane([create_call("a"),
                       message_call("send", "focus on the second host"),
                       text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        sent = self._receipt(session, "conversation_message")
        self.assertTrue(sent["accepted"])
        inbox = self._records(session, "inbox:")
        self.assertEqual([message["delivery"] for message in inbox.values()],
                         ["consumed"])
        # 子对话下一请求按接纳顺序携带内部消息;父级完成前先等待子项收尾
        child_request = next(request for request in protocol.requests
                             if CHILD_MARKER in request["payload"]["messages"][0]
                             ["content"])
        internal = child_request["payload"]["messages"][2]
        self.assertIn("Internal message from conversation", internal["content"])
        self.assertIn("focus on the second host", internal["content"])

    async def test_generation_limit_hides_and_rejects_deep_creation(self):
        parent = Lane([create_call("a"), text_result("done")])
        child = Lane([tool_result(("conversation_create",
                                   '{"key": "g", "target": "probe"}')),
                      tool_result(("end", '{"answer": "deep"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol, delegation=dict(DELEGATION, maxGeneration=1))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        # 第 1 代请求的工具面不暴露 create;伪造调用得到拒绝回执而非子对话
        child_request = next(request for request in protocol.requests
                             if CHILD_MARKER in request["payload"]["messages"][0]
                             ["content"])
        names = [spec["name"] for spec in child_request["payload"]["tools"]]
        self.assertNotIn("conversation_create", names)
        calls = self._records(session, "call:")
        deep = next(call for call in calls.values()
                    if call["name"] == "conversation_create"
                    and call.get("error", {}).get("code")
                    == "delegation-generation-limit")
        self.assertEqual(deep["status"], "failed")
        self.assertEqual(len(self._records(session, "conversation:child:")), 1)

    async def test_capacity_limit_rejects_beyond_max_children(self):
        parent = Lane([tool_result(("conversation_create",
                                    '{"key": "a", "target": "probe", '
                                    '"material": "one"}'),
                                   ("conversation_create",
                                    '{"key": "b", "target": "probe", '
                                    '"material": "two"}')),
                       text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "ok"}'))])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}),
                               delegation=dict(DELEGATION, maxChildren=1))
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        calls = self._records(session, "call:")
        rejected = next(call for call in calls.values()
                        if call.get("error", {}).get("code") == "delegation-capacity")
        self.assertEqual(rejected["status"], "failed")
        self.assertEqual(len(self._records(session, "conversation:child:")), 1)

    async def test_parent_interrupt_consumes_send_then_waits_for_live_child(self):
        parent_gate, child_gate = asyncio.Event(), asyncio.Event()
        send_gate = asyncio.Event()
        def send(request):
            parent_id = PARENT_ID.search(request["payload"]["messages"][0]["content"]).group(1)
            return tool_result(("conversation_message", json.dumps({"conversationId": parent_id,
                "mode": "send", "content": "child evidence"})))
        parent = Lane([create_call("a"), (parent_gate, text_result("stale")), text_result("fresh")])
        child = Lane([(send_gate, send), (child_gate, tool_result(("end", '{"answer":"done"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol)
        root = await session.submit(request_id="r1", content="q")
        await _until(lambda: parent.streams == 2 and child.streams == 1)
        send_gate.set()
        await _until(lambda: child.streams == 2)
        fix = await session.submit(request_id="fix", content="correction", mode="interrupt", turn_id=self._parent_turn(session))
        await _until(lambda: parent.streams == 3)
        messages = protocol.requests[-1]["payload"]["messages"]
        self.assertLess(next(i for i, m in enumerate(messages) if "child evidence" in m["content"]),
                        next(i for i, m in enumerate(messages) if m["content"] == "correction"))
        self.assertEqual(next(iter(session._children.values())).conversation["status"], "working")
        self.assertFalse(root._done.is_set())
        child_gate.set()
        self.assertEqual(await asyncio.wait_for(fix.wait(), 2), {"status": "completed", "output": "fresh"})

    async def test_running_child_and_continuation_share_last_frozen_slot(self):
        child_gate = asyncio.Event()
        child = Lane([(child_gate, text_result("one more round"))])
        parent = Lane([create_call("a"), (asyncio.Event(), text_result("old")), text_result("join")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol, limits={"maxModelCalls": 4},
                               configuration={"limits": {"maxModelCalls": {"min": 1, "max": 4}}})
        root = await session.submit(request_id="r1", content="q")
        await _until(lambda: parent.streams == 2 and child.streams == 1)
        fix = await session.submit(request_id="fix", content="correct", mode="interrupt", turn_id=self._parent_turn(session))
        await _until(lambda: parent.streams == 3)
        child_gate.set()
        outcome = await asyncio.wait_for(root.wait(), 2)
        self.assertEqual(outcome["code"], "model-call-limit")
        self.assertEqual(await fix.wait(), outcome)
        self.assertEqual(len(self._records(session, "request:")), 4)
        self.assertEqual(child.streams, 1)

    async def test_claim_rearms_active_child_sampling_deadline(self):
        child = Lane([(asyncio.Event(), text_result("late"))])
        parent = Lane([create_call("a"), (asyncio.Event(), text_result("stale")), text_result("wait")])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol, limits={"timeoutMs": 60000},
                               configuration={"limits": {"timeoutMs": {"min": 100, "max": 60000}}})
        root = await session.submit(request_id="r1", content="q")
        await _until(lambda: parent.streams == 2 and child.streams == 1)
        child_observation = next(obs for (ref, _), obs in session._attempt_observations.items()
                                 if session._journal.records["request:" + ref]["origin"] == "child-interactive")
        session.configure({"limits": {"timeoutMs": 200}}, branch_id=session._inputs["r1"]["branchId"])
        fix = await session.submit(request_id="fix", content="correct", mode="interrupt", turn_id=self._parent_turn(session))
        await _until(lambda: parent.streams == 3)
        self.assertEqual(child_observation.deadline_at, session._inputs["fix"]["deadlineAt"])
        outcome = await asyncio.wait_for(root.wait(), 2)
        self.assertEqual(await fix.wait(), outcome)
        self.assertEqual(outcome["code"], "deadline")
        self.assertTrue(child_observation.deadline_reached)

    async def test_observe_wait_excludes_parent_interrupt(self):
        from solaris_agent import ServiceError
        released = asyncio.Event()
        child = Lane([(released, tool_result(("end", '{"answer":"done"}')))])
        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        session = self._create(RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        root = await session.submit(request_id="r1", content="q")
        await _until(lambda: any(c["name"] == "conversation_observe" and c["status"] == "running" for c in session._calls.values()))
        for turn, code in [(self._parent_turn(session), "no-interruptible-answer"),
                           (next(iter(session._children.values())).turn_id, "turn-not-found")]:
            with self.subTest(turn=turn), self.assertRaisesRegex(ServiceError, code):
                await session.submit(request_id="fix", content="correct", mode="interrupt", turn_id=turn)
        released.set()
        self.assertEqual((await asyncio.wait_for(root.wait(), 2))["status"], "completed")

    async def test_parent_completion_waits_for_the_children(self):
        gate = asyncio.Event()
        parent = Lane([create_call("a"), text_result("done")])
        child = Lane([(gate, tool_result(("end", '{"answer": "slow"}')))])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        # 子项被门控时,完成候选不得提前提交
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(submission.wait(), 0.2)
        gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        children = self._records(session, "conversation:child:")
        child_key = next(iter(children))
        # 主 turn 的终态归它自己的记录(输入只保留投递态)。
        turn_key = "turn:" + session._journal.records["input:r1"]["turnId"]
        self.assertLess(self._seq_of(session, child_key, "completed"),
                        self._seq_of(session, turn_key, "completed"))

    async def test_cancel_stops_the_child_subtree(self):
        parent_gate = asyncio.Event()
        deep_gate = asyncio.Event()
        parent = Lane([create_call("c"),
                       (parent_gate, cancel_child()),
                       text_result("done")])
        child = Lane([tool_result(("conversation_create",
                                   '{"key": "g", "target": "probe"}')),
                      (deep_gate, text_result("never")),
                      (deep_gate, text_result("never"))])
        session = self._create(RouterProtocol({PARENT_MARKER: parent,
                                               CHILD_MARKER: child}))
        submission = await session.submit(request_id="r1", content="go")
        await asyncio.sleep(0.05)
        parent_gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        cancelled = self._receipt(session, "conversation_cancel")
        self.assertEqual(cancelled["status"], "cancelled")
        children = self._records(session, "conversation:child:")
        self.assertEqual(sorted(record["status"] for record in children.values()),
                         ["cancelled", "cancelled"])
        turns = self._records(session, "turn:")
        self.assertEqual(sorted(turn["status"] for turn in turns.values()),
                         ["cancelled", "cancelled", "completed"])

    async def test_recovery_resumes_the_admitted_wait(self):
        gate = asyncio.Event()
        session_id = str(uuid4())
        parent = Lane([create_call("c"),
                       tool_result(("conversation_observe", '{"wait": true}'))])
        # 孙级与子级共用同一 target 前缀(同 lane):其崩溃前的采样被门控在途中
        child = Lane([tool_result(("conversation_create",
                                   '{"key": "g", "target": "probe"}')),
                      observe_child(),
                      (gate, text_result("never"))])
        grandchild = Lane([(gate, tool_result(("end", '{"answer": "never"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol, session_id=session_id)
        await session.submit(request_id="r1", content="go")
        await asyncio.sleep(0.05)
        # 中断:父级与子级都挂在已接纳的 observe 等待上,孙级在采样中
        await self.server.close()
        self.server = None
        before = set(self._records(session, "conversation:child:"))
        self.assertEqual(len(before), 2)
        resumed_parent = Lane([text_result("resumed")])
        resumed_child = Lane([tool_result(("end", '{"answer": "late"}'))])
        reopened = self._create(RouterProtocol({PARENT_MARKER: resumed_parent,
                                                CHILD_MARKER: resumed_child}),
                                session_id=session_id)
        self.assertTrue(reopened.recover())
        replayed = await reopened.submit(request_id="r1", content="go")
        self.assertEqual(await replayed.wait(),
                         {"status": "completed", "output": "resumed"})
        after = self._records(reopened, "conversation:child:")
        # 稳定身份:同一批子对话被续用,孙级以 result-unknown 收尾,子级完成
        self.assertEqual(set(after), before)
        by_status = sorted((record["status"], record.get("code"),
                            record.get("candidate")) for record in after.values())
        self.assertEqual(by_status, [("completed", None, {"answer": "late"}),
                                     ("failed", "result-unknown", None)])
        calls = self._records(reopened, "call:")
        waits = [call for call in calls.values()
                 if call["name"] == "conversation_observe"]
        self.assertEqual({call["status"] for call in waits}, {"succeeded"})
        receipts = [json.loads(message["content"])
                    for message in reopened.messages(limit=200)["messages"]
                    if message.get("role") == "tool"]
        observed = next(value for value in receipts
                        if value.get("reason") == "completed")
        self.assertEqual(observed["items"][0]["status"], "completed")

    async def test_same_key_create_finds_the_same_child_or_reports_conflict(self):
        parent = Lane([create_call("a"),
                       create_call("a", material="different"),
                       create_call("a"),
                       text_result("done")])
        child = Lane([tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        # 同 turn 同 key:重试找回同一子项,更换材料报冲突,不重复创建
        creates = [json.loads(message["content"])
                   for message in session.messages(limit=200)["messages"]
                   if message.get("role") == "tool"
                   and message.get("name") == "conversation_create"
                   and message["content"].startswith("{")]
        self.assertEqual(len({value["conversationId"] for value in creates}), 1)
        calls = self._records(session, "call:")
        conflict = next(call for call in calls.values()
                        if call.get("error", {}).get("code")
                        == "delegation-key-conflict")
        self.assertEqual(conflict["status"], "failed")
        self.assertEqual(len(self._records(session, "conversation:child:")), 1)

    def test_declaration_validation_and_reserved_tool_names(self):
        from solaris_agent import (ServiceError, define_interactive_channel,
                                   define_tool)
        with self.assertRaises(ServiceError) as raised:
            define_tool(name="conversation_create", description="x",
                        parameters={"type": "object"}, execute=lambda _c: None)
        self.assertEqual(raised.exception.code, "reserved-tool-name")
        for bad in ({"maxGeneration": 1, "targets": {}},
                    {"maxGeneration": 1, "maxChildren": 0, "targets": {}},
                    {"maxGeneration": "1", "maxChildren": 1, "targets": {}},
                    {"maxGeneration": 1, "maxChildren": 1,
                     "targets": {"probe": {"model": "prov/text",
                                           "instructions": "x"}}}):
            with self.assertRaises(ServiceError) as raised:
                define_interactive_channel(name="chat", version="1",
                                           model="prov/text", instructions="x",
                                           delegation=bad)
            self.assertEqual(raised.exception.code, "invalid-delegation")


if __name__ == "__main__":
    unittest.main()
