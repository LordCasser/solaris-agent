"""P0 第三批回归(Rust F5-F7 review 证实的 Python 同族缺陷):授权窗口内的停止。

第二轮把 settled 复查放在"进 batch 之前"(`_after_result`、调查 `handle`)。但
一个批次里还有别的 await:前一个调用停在宿主 `execute` 上时,另一个任务可以把
停止决定落盘并闭合本 turn 全部未配对调用(未启动的调用也被闭合为 not-executed
并配对回执);授权返回后、真正派发前若不复查,后面的调用仍会把外部动作做到停止
之后,并把已闭合的 call 改回 running、再配第二条回执。委派 child 的 `close` 同
样缺 working 守卫:模型侧 `conversation_cancel` 收束子树后,child 自己的迟到 end
会把 cancelled 改写成 completed 并发布候选。

逐项守卫与变异负控(删除对应守卫后本文件必有测试转红):
- M1 `batch._dispatch_allowed`:派发前逐 call 复查输入是否已 settled;
- M2 `receipt.open_running` 幂等守卫:已非 running 的调用不被改回 running;
- M3 `delegation.child.close` working 守卫:非 working 的 child 不被迟到终态改写。
"""

import asyncio
import json
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.core.conversation.delegation import child as delegation_child
from solaris_agent.session import session as session_module

from .fakes import PRINCIPAL, PROVIDER

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
ANY_SCHEMA = {"type": "object"}
PARENT_MARKER = "Chat briefly."
CHILD_MARKER = "Probe deeply."
INVESTIGATION_MARKER = "Investigate deeply."
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA}}}
CONVERSATION_ID = re.compile(r'"conversationId": "([0-9a-f-]{36})"')


def text_result(text):
    """One plain completion result event."""
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(*calls):
    """One tool-call result event; each call is a (name, raw-arguments) pair."""
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": f"call_{index}", "name": name, "arguments": arguments}
                          for index, (name, arguments) in enumerate(calls)]}


def create_call(key):
    return tool_result(("conversation_create",
                        json.dumps({"key": key, "target": "probe",
                                    "material": "find it"})))


def observe_created_child():
    """A blocking observe on the newest child the caller created."""
    def build(request):
        return tool_result(("conversation_observe",
                            json.dumps({"conversationIds": [_last_created_id(request)],
                                        "wait": True})))
    return build


def cancel_created_child():
    """A conversation_cancel addressed to the newest created child."""
    def build(request):
        return tool_result(("conversation_cancel",
                            json.dumps({"conversationId": _last_created_id(request)})))
    return build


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


class ParkedProtocol:
    """One stream that parks until released and swallows cooperative cancellation."""

    def __init__(self, result):
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.requests = []
        self._result = result

    def stream(self, request):
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            await self.release.wait()
        yield dict(self._result)


class Lane:
    """One conversation's scripted lane; items may park on a gate first.

    A parked stream swallows cooperative cancellation the way a provider that
    ignores the stop signal does, so its result can still land after another
    conversation's closure batch committed. `parked` (when given) is set the
    moment the stream is in flight, which is what makes the test's ordering
    deterministic instead of raced.
    """

    def __init__(self, items):
        self.items = list(items)
        self.requests = []

    def stream(self, request):
        self.requests.append(request)
        gate, result = self.items.pop(0)
        return self._stream(gate, result)

    async def _stream(self, gate, result):
        if gate is not None:
            gate.parked.set()
            try:
                await gate.release.wait()
            except asyncio.CancelledError:
                await gate.release.wait()
        value = result(self.requests[-1]) if callable(result) else result
        yield dict(value)


class Gate:
    """The two events one parked lane needs: in-flight, and release."""

    def __init__(self):
        self.parked = asyncio.Event()
        self.release = asyncio.Event()


def _child_of(session):
    """The (single) child carrier this scenario created."""
    assert session._children, "no child created yet"
    return next(iter(session._children.values()))


def _unpaired(messages):
    """The callRefs of toolCalls in `messages` that still have no receipt."""
    refs = {call["callRef"] for message in messages
            if message["role"] == "assistant"
            for call in message.get("toolCalls", [])}
    paired = {message["callRef"] for message in messages
              if message["role"] == "tool"}
    return refs - paired


class RouterProtocol:
    """Protocol double routing each stream to a lane by its system prefix."""

    def __init__(self, lanes):
        self.lanes = lanes
        self.calls = 0
        self.requests = []

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        marker = request["payload"]["messages"][0]["content"]
        for key, lane in self.lanes.items():
            if key in marker:
                return lane.stream(request)
        raise AssertionError("unknown conversation lane: " + marker[:40])


class HoldingTool:
    """One host tool whose external action parks inside `execute`.

    It swallows cooperative cancellation the way a non-cooperative transport
    does, so the driver keeps running to the batch's next call — exactly the
    window in which the saved stop decision must still win.
    """

    def __init__(self, name="echo"):
        self.name = name
        self.release = asyncio.Event()
        self.contexts = []

    def __call__(self, context):
        self.contexts.append(context)
        return self._run()

    async def _run(self):
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            await self.release.wait()
        return {"held": True}

    @property
    def definition(self):
        return define_tool(name=self.name, description="Echo one word.",
                           parameters=ANY_SCHEMA, execute=self)


async def _wait_for(what, predicate):
    """Wait until one committed fact appears; the order these tests rely on."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 2.0
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError("condition never reached: " + what)
        await asyncio.sleep(0.01)


class P0CTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-p0c-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
                await self.server.close()
        self._temp.cleanup()

    # ---- journal readers -----------------------------------------------------

    def _changes(self, session, channel="chat"):
        path = self.data_dir / channel / (session.session_id + ".jsonl")
        return [change for line in path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    def _final_calls(self, session, channel="chat"):
        """The last committed value of every call record, in first-write order."""
        changes = self._changes(session, channel)
        latest = {}
        for change in changes:
            if change["id"].startswith("call:"):
                latest[change["id"]] = change["value"]
        order = [change["id"] for change in changes
                 if change["id"].startswith("call:")]
        return [latest[ref] for ref in dict.fromkeys(order)]

    def _receipts(self, session, call_ref, channel="chat"):
        """Every committed tool receipt of one callRef: its pairing count."""
        return [change["value"] for change in self._changes(session, channel)
                if change["id"].startswith("message:")
                and change["value"].get("role") == "tool"
                and change["value"].get("callRef") == call_ref]

    def _record(self, session, identifier, channel="chat"):
        value = None
        for change in self._changes(session, channel):
            if change["id"] == identifier:
                value = change["value"]
        return value

    def _writes(self, session, identifier, channel="chat"):
        return [change["value"] for change in self._changes(session, channel)
                if change["id"] == identifier]

    # ---- assembly ------------------------------------------------------------

    def _interactive(self, protocol, registered=(), delegation=None):
        names = [tool.name for tool in registered]
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER,
            tools=names or None, delegation=delegation)
        # 同声明重启才保持兼容:重开助手复用创建时的工具面与委派声明。
        self._declared_tools, self._declared_delegation = names or None, delegation
        self._registered = list(registered)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=list(registered))
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def _reopen(self, protocol, session_id):
        """Close the current server, then reopen the same volume."""
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            await self.server.close()
        self.server = None
        channel = define_interactive_channel(name="chat", version="1",
                                             model="prov/text",
                                             instructions=PARENT_MARKER,
                                             tools=self._declared_tools,
                                             delegation=self._declared_delegation)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=self._registered)
        return self.server.create_session(channel="chat", session_id=session_id,
                                          principal=PRINCIPAL)

    def _workflow(self, protocol, advance, registered=()):
        configurations = {"probe": {"model": "prov/text",
                                    "instructions": INVESTIGATION_MARKER,
                                    "end": END_SCHEMA,
                                    "tools": [tool.name for tool in registered]}}
        channel = define_workflow_channel(
            name="flow", version="1", execute={"configurations": configurations},
            initial=lambda content: json.loads(content), advance=advance)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=list(registered))
        return self.server.create_session(channel="flow", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def _cancel(self, session):
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            return await session.cancel()

    async def _let_driver_finish(self, session, request_id):
        """Wait for the driving task that ignored cancellation to settle."""
        settled = await session._submissions[request_id]._join(2.0)
        self.assertTrue(settled, "the driving task never settled")

    # ---- M1 + M2: 停止落在本批前一个调用的执行/授权窗口内 ---------------------

    async def test_stop_in_the_window_executes_nothing_and_pairs_each_call_once(self):
        hold = HoldingTool()
        protocol = ScriptProtocol([tool_result(("echo", '{"first": 1}'),
                                               ("echo", '{"second": 2}')),
                                   text_result("after")])
        session = self._interactive(protocol, registered=[hold.definition])
        first = await session.submit(request_id="r1", content="go")
        # 第一个调用停在宿主 execute 上:停止决定此刻落盘并闭合本 turn 未配对调用
        await _wait_for("first call inside execute", lambda: hold.contexts)
        self.assertEqual(await self._cancel(session), {"status": "cancelled"})
        hold.release.set()
        await self._let_driver_finish(session, "r1")
        self.assertEqual(await first.wait(), {"status": "cancelled"})

        calls = self._final_calls(session)
        self.assertEqual(len(calls), 2, "两个调用各一条终态")
        in_flight, later = calls
        # 在途调用由停止批闭合;迟到结果不改写它、不补第二条回执
        self.assertEqual((in_flight["status"], in_flight["error"]["code"]),
                         ("failed", "cancelled"))
        self.assertEqual(len(self._receipts(session, in_flight["callRef"])), 1)
        # M1:第二个调用零外部动作——只有停在途的第一个调用到达过宿主
        self.assertEqual(len(hold.contexts), 1)
        self.assertEqual(hold.contexts[0]["callRef"], in_flight["callRef"])
        # M2:第二个调用保持停止批的闭合,不被改回 running、不重复配对
        self.assertEqual((later["status"], later["error"]["code"]),
                         ("not-executed", "cancelled"))
        self.assertEqual(later["prepared"], None)
        self.assertEqual(len(self._receipts(session, later["callRef"])), 1)
        self.assertEqual(self._receipts(session, later["callRef"])[0]["content"],
                         "Tool error: cancelled.")
        self.assertNotIn("running", [call["status"] for call in
                                     self._final_calls(session)])

        # 等价收尾:下一个 turn 的 wire 逐条配对,不携带未配对 toolCalls
        second = await session.submit(request_id="r2", content="again")
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "after"})
        wire = protocol.requests[-1]["payload"]["messages"]
        self.assertEqual(_unpaired(wire), set())

    async def test_later_read_artifact_in_the_window_stays_closed_and_paired(self):
        """同窗口内的系统 read_artifact:读取动作不执行,记录不被改写,回执仍恰一条。"""
        hold = HoldingTool()
        protocol = ScriptProtocol([tool_result(("echo", '{"first": 1}'),
                                               ("read_artifact",
                                                '{"artifactRef": "deadbeef",'
                                                ' "offset": 0, "limit": 8}')),
                                   text_result("after")])
        session = self._interactive(protocol, registered=[hold.definition])
        first = await session.submit(request_id="r1", content="go")
        await _wait_for("echo inside execute", lambda: hold.contexts)
        self.assertEqual(await self._cancel(session), {"status": "cancelled"})
        # 换掉 artifact 读取实现:窗口内的迟到批次若真去读,这里就会被记录
        from solaris_agent.core.tool import read_artifact

        reads_attempted = []

        def spy_read(carrier, prepared, owned):
            reads_attempted.append(prepared)
            raise ServiceError("artifact-not-found", 503)

        with mock.patch.object(read_artifact, "run", spy_read):
            hold.release.set()
            await self._let_driver_finish(session, "r1")
        self.assertEqual(await first.wait(), {"status": "cancelled"})
        # M1:停止决定落盘后,系统读取也不执行
        self.assertEqual(reads_attempted, [])

        reads = [call for call in self._final_calls(session)
                 if call["name"] == "read_artifact"]
        self.assertEqual(len(reads), 1)
        self.assertEqual((reads[0]["status"], reads[0]["error"]["code"]),
                         ("not-executed", "cancelled"))
        self.assertEqual(len(self._receipts(session, reads[0]["callRef"])), 1)
        self.assertEqual(self._receipts(session, reads[0]["callRef"])[0]["content"],
                         "Tool error: cancelled.")
        self.assertEqual(len(hold.contexts), 1)

    # ---- 调查载体同族:窗口内的停止对隔离调查同样生效 --------------------------
    async def test_investigation_window_executes_nothing_and_keeps_the_checkpoint(self):
        hold = HoldingTool()
        dispatched = []

        def counting_execute(context):
            dispatched.append(context["callRef"])
            return hold(context)

        tool = define_tool(name="echo", description="Echo one word.",
                           parameters=ANY_SCHEMA, execute=counting_execute)

        async def advance(_state, ctx):
            candidate = await ctx.investigate("k", "probe", "material")
            ctx.finish(candidate)

        protocol = ScriptProtocol([tool_result(("echo", '{"first": 1}'),
                                               ("echo", '{"second": 2}')),
                                   text_result("after")])
        session = self._workflow(protocol, advance, registered=[tool])
        submission = await session.submit(request_id="r1", content="{}")
        await _wait_for("investigation call inside execute", lambda: hold.contexts)
        self.assertEqual(await self._cancel(session), {"status": "cancelled"})
        hold.release.set()
        await self._let_driver_finish(session, "r1")
        self.assertEqual(await submission.wait(), {"status": "cancelled"})

        calls = self._final_calls(session, channel="flow")
        self.assertEqual([call["status"] for call in calls],
                         ["failed", "not-executed"])
        self.assertEqual([call["error"]["code"] for call in calls],
                         ["cancelled", "cancelled"])
        # M1:停止之后调查也不执行外部动作
        self.assertEqual(len(dispatched), 1)
        for call in calls:
            self.assertEqual(len(self._receipts(session, call["callRef"],
                                                channel="flow")), 1)
        # 调查条目保持停止批写入的终态:迟到批次不改候选也不改状态
        entry = self._record(session, "workflow", channel="flow")["investigations"]["k"]
        self.assertEqual((entry["status"], entry["code"]), ("failed", "cancelled"))
        self.assertNotIn("candidate", entry)

    # ---- 同一窗口下的委派系统调用:停止后不创建 child,会话仍可恢复 ------------

    async def test_delegation_create_after_the_stop_creates_no_child(self):
        """`conversation_create` 落在窗口里:停止之后不产生 child 或驱动任务。

        未复查时这一调用会真的建立 child(带驱动任务),留下一个父输入已
        cancelled 而 child 仍 working 的孤儿树:冷重放按"working 的父必须仍
        在工作"判 corrupt-session,会话再也恢复不了。
        """
        hold = HoldingTool()
        protocol = ScriptProtocol([tool_result(("echo", '{"first": 1}'),
                                               ("conversation_create",
                                                json.dumps({"key": "a", "target": "probe",
                                                            "material": "go"}))),
                                   text_result("after")])
        session = self._interactive(protocol, registered=[hold.definition],
                                    delegation=DELEGATION)
        first = await session.submit(request_id="r1", content="go")
        await _wait_for("echo inside execute", lambda: hold.contexts)
        self.assertEqual(await self._cancel(session), {"status": "cancelled"})
        hold.release.set()
        await self._let_driver_finish(session, "r1")
        self.assertEqual(await first.wait(), {"status": "cancelled"})

        # 停止之后没有任何 child 被创建,也没有驱动任务
        self.assertEqual(session._children, {})
        creates = [call for call in self._final_calls(session)
                   if call["name"] == "conversation_create"]
        self.assertEqual((creates[0]["status"], creates[0]["error"]["code"]),
                         ("not-executed", "cancelled"))
        self.assertEqual(len(self._receipts(session, creates[0]["callRef"])), 1)
        session_id = session.session_id

        reopened = await self._reopen(ScriptProtocol([text_result("next")]),
                                      session_id)
        self.assertEqual(reopened.view()["status"], "cancelled")
        reopened.recover()
        # 恢复不再因孤儿树判 corrupt-session:重放本身已通过形状与归属核对
        self.assertEqual(reopened._children, {})
        second = await reopened.submit(request_id="r2", content="again")
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "next"})

    # ---- M3: 迟到 end 不覆盖已取消的委派 child --------------------------------

    async def test_late_end_under_a_locally_cancelled_child_is_closed_not_executed(self):
        """模型侧取消 child 后,该 child 迟到的 end:只闭合,不发布候选。

        局部取消只把 child 自己的对话记录写成 cancelled,父输入仍在运行,
        所以 input-settled 复查看不见它。迟到结果因此由 child 自身的终态门
        挡在工具批次之前:终态、turn 与候选都不改写,调用闭合成
        not-executed/cancelled(不是被丢弃候选的 succeeded,也不是悬空
        running),声明与回执仍各恰一条并互相配对。
        """
        child_gate = Gate()
        cancel_gate = Gate()
        parent_gate = Gate()
        parent = Lane([(None, create_call("a")),
                       (cancel_gate, cancel_created_child()),
                       (parent_gate, text_result("done"))])
        child = Lane([(child_gate, tool_result(("end", '{"answer": "late"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._interactive(protocol, delegation=DELEGATION)
        submission = await session.submit(request_id="r1", content="go")

        # child 的第一轮已在途:父级此刻才派发 conversation_cancel 收束子树
        await asyncio.wait_for(child_gate.parked.wait(), 2)
        cancel_gate.release.set()
        await _wait_for("child cancelled by the model",
                        lambda: _child_of(session).conversation.get("status")
                        == "cancelled")
        carrier = _child_of(session)
        key = carrier.key
        cancelled_turn = dict(session._turns[carrier.turn_id])
        cancelled_record = dict(self._record(session, key))
        # 放行 child 自己那一轮的迟到 end:输入仍未收束,只有 child 自身终态挡得住
        child_gate.release.set()
        await _wait_for("late end call committed",
                        lambda: any(call["name"] == "end"
                                    for call in self._final_calls(session)))
        parent_gate.release.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})

        record = self._record(session, key)
        # M3:已 cancelled 的 child 不被迟到候选改写成 completed,也不发布候选
        self.assertEqual(record["status"], "cancelled")
        self.assertEqual(record.get("code"), "cancelled")
        self.assertNotIn("candidate", record)
        self.assertEqual(session._turns[carrier.turn_id], cancelled_turn)
        # 迟到 end 不再执行完成动作:调用按 child 自己的收束原因闭合,回执恰一条
        end_call = next(call for call in self._final_calls(session)
                        if call["name"] == "end")
        self.assertEqual((end_call["status"], end_call["error"]["code"]),
                         ("not-executed", "cancelled"))
        self.assertEqual(end_call["prepared"], None)
        self.assertNotIn("evidence", end_call)
        self.assertEqual(len(self._receipts(session, end_call["callRef"])), 1)
        # 迟到批次只入史它自己的 assistant+end 回执:取消批写入的终态字段一个都不改
        self.assertEqual(carrier.conversation["messageCount"],
                         cancelled_record["messageCount"] + 2)
        for field, value in cancelled_record.items():
            if field != "messageCount":
                self.assertEqual(record[field], value,
                                 f"迟到批次改写了已提交的 {field}")
        # child 对话历史仍逐条配对:迟到的 end 不留未配对 toolCalls
        self.assertEqual(_unpaired(carrier._history()), set())

    async def test_child_close_guard_rejects_any_late_terminal(self):
        """owner 侧守卫:非 working 的 child,迟到终态不改写记录也不改写 turn。"""
        parent = Lane([(None, create_call("a")),
                       (None, observe_created_child()),
                       (None, text_result("done"))])
        child = Lane([(None, tool_result(("end", '{"answer": "first"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._interactive(protocol, delegation=DELEGATION)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})

        carrier = session._children[next(iter(session._children))]
        self.assertEqual(carrier.conversation["status"], "completed")
        committed = self._record(session, carrier.key)
        turn_before = dict(session._turns[carrier.turn_id])
        revisions = len(self._writes(session, carrier.key))
        # 迟到的完成与迟到失败都不再改写:child 终态、候选与 turn 全部保持
        delegation_child.close(session, carrier, "completed",
                               candidate={"answer": "LATE"})
        delegation_child.close(session, carrier, "failed", code="tool-failed")
        self.assertEqual(self._record(session, carrier.key), committed)
        self.assertEqual(len(self._writes(session, carrier.key)), revisions)
        self.assertEqual(session._turns[carrier.turn_id], turn_before)

    async def test_late_end_under_a_cancelled_child_is_closed_not_executed(self):
        """会话停止落在 child 的模型轮里:迟到的 end 按收束原因闭合。

        child 的 `handle` 没有进 batch 前的 settled 复查(第二轮只修了主 turn 与
        调查),所以这一路会走到 end 的派发点。停止已落盘时该调用不再执行完成
        动作:call 记录是 not-executed/cancelled(不是被丢弃候选的 succeeded,
        也不是悬空 running),回执恰一条,child 仍 cancelled。
        """
        child_gate = Gate()
        parent = Lane([(None, create_call("a")),
                       (None, observe_created_child()),
                       (None, text_result("done"))])
        child = Lane([(child_gate, tool_result(("end", '{"answer": "late"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._interactive(protocol, delegation=DELEGATION)
        submission = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(child_gate.parked.wait(), 2)
        carrier = _child_of(session)
        key = carrier.key
        self.assertEqual(carrier.conversation["status"], "working")
        # child 那一轮仍在途时保存停止决定:级联收束子树并闭合其未配对调用
        self.assertEqual(await self._cancel(session), {"status": "cancelled"})
        child_gate.release.set()
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        await _wait_for("late end call committed",
                        lambda: any(call["name"] == "end"
                                    for call in self._final_calls(session)))

        # M3:迟到的 end 不把已取消的 child 改写成 completed,也不发布候选
        record = self._record(session, key)
        self.assertEqual(record["status"], "cancelled")
        self.assertNotIn("candidate", record)
        # M1:该调用不再执行完成动作——记录是 not-executed/cancelled
        end_call = next(call for call in self._final_calls(session)
                        if call["name"] == "end")
        self.assertEqual((end_call["status"], end_call["error"]["code"]),
                         ("not-executed", "cancelled"))
        self.assertNotIn("evidence", end_call)
        self.assertEqual(len(self._receipts(session, end_call["callRef"])), 1)
        # child 历史仍可配对:不留悬空 toolCalls
        self.assertEqual(_unpaired(carrier._history()), set())

    # ---- 扫清兜底:停止决定之后才提交的 running 调用 ---------------------------

    async def test_running_call_committed_after_the_stop_is_swept_before_reuse(self):
        """残留形态(第二轮 P0-A(c))在下一轮前按收束原因闭合并配对。"""
        protocol = ParkedProtocol(text_result("held"))
        session = self._interactive(protocol)
        first = await session.submit(request_id="r1", content="go")
        await _wait_for("model round parked", lambda: protocol.started.is_set())
        self.assertEqual(await self._cancel(session), {"status": "cancelled"})
        protocol.release.set()
        await self._let_driver_finish(session, "r1")
        self.assertEqual(await first.wait(), {"status": "cancelled"})

        turn = next(change["value"] for change in self._changes(session)
                    if change["id"].startswith("turn:"))
        stranded_ref = str(uuid4())
        call = {"callRef": stranded_ref, "id": "call_9", "name": "echo",
                "arguments": '{"word": "stranded"}'}
        conversation = dict(session.conversation)
        index = conversation["messageCount"]
        batch = [{"id": f"message:{conversation['conversationId']}:{index}",
                  "value": {"index": index, "role": "assistant", "content": "",
                            "turnId": turn["turnId"], "toolCalls": [call]}},
                 {"id": "conversation:main",
                  "value": {**conversation, "messageCount": index + 1}},
                 {"id": "call:" + stranded_ref,
                  "value": {"callRef": stranded_ref, "name": "echo",
                            "rawArguments": '{"word": "stranded"}',
                            "prepared": None, "status": "running",
                            "turnId": turn["turnId"],
                            "requestId": turn["requestId"]}}]
        session._journal.append(batch)
        session._apply_batch(batch)
        session_id = session.session_id

        reopened = await self._reopen(ScriptProtocol([text_result("fresh")]),
                                      session_id)
        self.assertEqual(reopened.view()["status"], "cancelled")
        reopened.recover()
        second = await reopened.submit(request_id="r2", content="again")
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "fresh"})
        swept = [call for call in self._final_calls(reopened)
                 if call["callRef"] == stranded_ref]
        self.assertEqual((swept[-1]["status"], swept[-1]["error"]["code"]),
                         ("failed", "cancelled"))
        self.assertEqual(len(self._receipts(reopened, stranded_ref)), 1)
        self.assertNotIn("running", [call["status"] for call in
                                     self._final_calls(reopened)])


if __name__ == "__main__":
    unittest.main()
