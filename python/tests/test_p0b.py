"""P0 second-batch regressions: stop priority, authorization consistency, arguments.

覆盖 review 实测的三项:
- P0-A 轮内停止优先——吞取消的迟到 toolCalls 结果零外部执行、迟到 end 不改写
  已取消调查、取消后遗留的 running 调用在下一轮/恢复前闭合(wire 配对不变);
- P0-B 授权-执行一致——授权看到 parse 后的 prepared 值,执行用同一份快照;
- P0-C 参数唯一持久——>64KB 参数引用化,200KB/490KB(含引号逃逸)/520KB 场景
  全部完成且每批 ≤1MiB,超限参数派发前拒绝。
"""

import asyncio
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool,
                           define_workflow_channel)

from .fakes import PRINCIPAL, PROVIDER, make_interactive_server

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
ECHO_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
               "required": ["word"]}
BLOB_SCHEMA = {"type": "object", "properties": {"blob": {"type": "string"}},
               "required": ["blob"]}


def text_result(text):
    """One plain completion result event."""
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(*calls):
    """One tool-call result event; each call is a (name, raw-arguments) pair."""
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": f"call_{index}", "name": name, "arguments": arguments}
                          for index, (name, arguments) in enumerate(calls)]}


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


class SwallowProtocol:
    """Provider double that swallows cancellation, then yields its result.

    Models a transport ignoring cooperative cancellation: the saved stop
    decision must keep winning over whatever arrives late.
    """

    def __init__(self, results):
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            await self.release.wait()
        yield dict(self._results.pop(0))


class P0BTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-p0b-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _journal_path(self, session, channel="chat"):
        return self.data_dir / channel / (session.session_id + ".jsonl")

    def _changes(self, session, channel="chat"):
        return [change for line in self._journal_path(session, channel)
                .read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    def _values(self, session, prefix, channel="chat"):
        return [change["value"] for change in self._changes(session, channel)
                if change["id"].startswith(prefix)]

    def _blob_tool(self, executed, parse=None):
        def run(context):
            executed.append(context)
            return {"saw": len(context["arguments"]["blob"])}
        return define_tool(name="echo", description="Echo one blob.",
                           parameters=BLOB_SCHEMA, execute=run, parse=parse)

    async def _late_cancel(self, session, protocol):
        """Save the stop decision while the provider holds its stream."""
        from solaris_agent.session import session as session_module
        await asyncio.wait_for(protocol.started.wait(), 1)
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            self.assertEqual(await session.cancel(), {"status": "cancelled"})
        protocol.release.set()
        await asyncio.sleep(0.15)

    # ---- P0-A(a): interactive 轮内停止优先 -----------------------------------

    async def test_late_toolcalls_after_stop_execute_nothing_and_stay_pairable(self):
        executed = []
        late = {"type": "result", "text": "", "stop": "tools",
                "toolCalls": [{"id": "c0", "name": "echo",
                               "arguments": '{"word": "late"}'}]}
        protocol = SwallowProtocol([late, text_result("after")])
        session = await self._interactive(protocol, tools=[self._blob_tool(executed)])
        first = await session.submit(request_id="r1", content="q")
        await self._late_cancel(session, protocol)
        self.assertEqual(await first.wait(), {"status": "cancelled"})
        # 迟到的 toolCalls 结果整体丢弃:零外部执行,assistant 事实不入史
        self.assertEqual(executed, [])
        self.assertEqual(self._values(session, "call:"), [])
        self.assertEqual([message["role"] for message in
                          session.messages()["messages"]], ["user"])
        # 下一轮请求历史不携带任何未配对 toolCalls
        second = await session.submit(request_id="r2", content="next")
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "after"})
        wire = protocol.requests[1]["payload"]["messages"]
        calls = [call for message in wire if message["role"] == "assistant"
                 for call in message.get("toolCalls", [])]
        self.assertEqual(calls, [])

    # ---- P0-A(b): workflow 迟到 end 不改写已取消调查 -------------------------

    async def test_late_end_after_stop_keeps_the_investigation_cancelled(self):
        async def advance(_state, ctx):
            candidate = await ctx.investigate("k", "probe", "material")
            ctx.finish(candidate)

        late = {"type": "result", "text": "", "stop": "tools",
                "toolCalls": [{"id": "e0", "name": "end",
                               "arguments": '{"answer": "late"}'}]}
        protocol = SwallowProtocol([late])
        session = await self._workflow(protocol, advance)
        submission = await session.submit(request_id="r1", content="{}")
        await self._late_cancel(session, protocol)
        await submission.wait()
        # 停止决定优先:调查条目保持 failed/cancelled,迟到候选不得改写状态
        entries = self._values(session, "workflow", channel="flow")
        self.assertEqual(entries[-1]["investigations"]["k"],
                         {"conversationKey": "conversation:investigation:k",
                          "status": "failed", "code": "cancelled"})
        self.assertEqual(self._values(session, "call:", channel="flow"), [])
        self.assertEqual(session.view()["status"], "cancelled")

    async def test_commit_candidate_never_rewrites_a_closed_investigation(self):
        async def advance(_state, ctx):
            candidate = await ctx.investigate("k", "probe", "material")
            ctx.finish(candidate)

        protocol = ScriptProtocol([tool_result(("end", '{"answer": "first"}'))])
        session = await self._workflow(protocol, advance)
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "first"}})
        from solaris_agent.core.execution.workflow import investigation
        carrier = session._investigations["conversation:investigation:k"]
        revisions = len(self._values(session, "workflow", channel="flow"))
        # 已闭合(completed)条目同样不被迟到提交改写
        committed = investigation.commit_candidate(
            session, carrier, {"answer": "LATE"}, [])
        self.assertFalse(committed)
        self.assertEqual(len(self._values(session, "workflow", channel="flow")),
                         revisions)
        final = self._values(session, "workflow", channel="flow")[-1]
        self.assertEqual(final["investigations"]["k"]["candidate"],
                         {"answer": "first"})

    # ---- P0-A(c): 取消后遗留的 running 调用在下一轮前闭合 ---------------------

    async def test_stranded_running_call_closes_before_the_next_turn(self):
        executed = []
        hold = SwallowProtocol([text_result("held")])
        session = await self._interactive(hold, tools=[self._blob_tool(executed)])
        first = await session.submit(request_id="r1", content="q")
        await self._late_cancel(session, hold)
        await first.wait()
        # 构造 P0-2 遗留形态:取消决定之后才提交的 assistant toolCalls + running 调用
        turn_id = next(change["value"]["turnId"] for change in
                       self._changes(session) if change["id"].startswith("turn:"))
        call_ref = str(uuid4())
        conversation = dict(session.conversation)
        index = conversation["messageCount"]
        stranded = {"index": index, "role": "assistant", "content": "",
                    "turnId": turn_id,
                    "toolCalls": [{"callRef": call_ref, "id": "c9",
                                   "name": "echo",
                                   "arguments": '{"word": "stranded"}'}]}
        batch = [{"id": f"message:{conversation['conversationId']}:{index}",
                  "value": stranded},
                 {"id": "conversation:main",
                  "value": {**conversation, "messageCount": index + 1}},
                 {"id": "call:" + call_ref,
                  "value": {"callRef": call_ref, "name": "echo",
                            "rawArguments": '{"word": "stranded"}',
                            "prepared": None, "status": "running",
                            "turnId": turn_id, "requestId": "r1"}}]
        session._journal.append(batch)
        session._apply_batch(batch)
        await self.server.close()
        self.server = None
        # 重启(同一声明面):恢复后下一轮前闭合,wire 不再携带未配对 toolCalls
        reopened = make_interactive_server(self.data_dir,
                                           ScriptProtocol([text_result("fresh")]),
                                           tools=["echo"],
                                           registered=[self._blob_tool(executed)],
                                           instructions="Chat.")
        self.server = reopened
        restored = reopened.create_session(channel="chat",
                                           session_id=session.session_id,
                                           principal=PRINCIPAL)
        restored.recover()
        second = await restored.submit(request_id="r2", content="again")
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "fresh"})
        calls = self._values(restored, "call:")
        self.assertEqual((calls[-1]["status"], calls[-1]["error"]["code"]),
                         ("failed", "cancelled"))
        history = restored.messages()["messages"]
        self.assertEqual(history[-2]["role"], "tool")
        self.assertEqual(history[-2]["callRef"], call_ref)
        assistant_refs = {call["callRef"] for message in history
                          if message["role"] == "assistant"
                          for call in message.get("toolCalls", [])}
        tool_refs = {message["callRef"] for message in history
                     if message["role"] == "tool"}
        self.assertEqual(assistant_refs - tool_refs, set())

    # ---- P0-B: 授权-执行一致 --------------------------------------------------

    async def test_authorization_and_execution_share_the_prepared_value(self):
        executed, accesses = [], []

        def parse(value):
            return {"word": value["word"].upper()}

        def authorize(access):
            accesses.append(access)
            return True

        tool = define_tool(name="echo", description="Echo one word.",
                           parameters=ECHO_SCHEMA, parse=parse,
                           execute=lambda context: executed.append(context) or {})
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   text_result("done")])
        session = await self._interactive(protocol, tools=[tool], authorize=authorize)
        await (await session.submit(request_id="r1", content="q")).wait()
        tool_access = next(access for access in accesses if "tool" in access)
        # 授权看到 parse 后的值;执行派发同一份快照;记录持久同一份
        self.assertEqual(tool_access["tool"],
                         {"name": "echo", "arguments": {"word": "HI"}})
        self.assertEqual(executed[0]["arguments"], {"word": "HI"})
        terminal = self._values(session, "call:")[-1]
        self.assertEqual(terminal["rawArguments"], '{"word": "hi"}')
        self.assertEqual(terminal["prepared"], {"word": "HI"})

    async def test_parse_failure_stays_before_authorization(self):
        executed, accesses = [], []

        def authorize(access):
            accesses.append(access)
            return True

        protocol = ScriptProtocol([tool_result(("echo", '{"word": 5}')),
                                   text_result("done")])
        session = await self._interactive(protocol, tools=[self._blob_tool(executed)],
                                    authorize=authorize)
        await (await session.submit(request_id="r1", content="q")).wait()
        self.assertEqual(executed, [])
        self.assertEqual([access for access in accesses if "tool" in access], [])
        terminal = self._values(session, "call:")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("failed", "invalid-arguments"))

    # ---- P0-C: 参数唯一持久 ---------------------------------------------------

    async def test_oversized_arguments_complete_referenced_with_small_batches(self):
        scenarios = {"plain-200k": "x" * 200_000,
                     "quoted-490k": 'a"' * 245_000,
                     "plain-520k": "y" * 520_000}
        for label, blob in scenarios.items():
            with self.subTest(label=label):
                executed = []
                raw = json.dumps({"blob": blob}, ensure_ascii=False,
                                 separators=(",", ":"))
                serialized = json.dumps(raw, ensure_ascii=False,
                                        separators=(",", ":")).encode("utf-8")
                digest = hashlib.sha256(serialized).hexdigest()
                read_arguments = json.dumps(
                    {"artifactRef": digest, "offset": 0, "limit": 8},
                    ensure_ascii=False, separators=(",", ":"))
                protocol = ScriptProtocol([tool_result(("echo", raw)),
                                           tool_result(("read_artifact",
                                                        read_arguments)),
                                           text_result("done")])
                session = await self._interactive(
                    protocol, tools=[self._blob_tool(executed)])
                submission = await session.submit(request_id="r1", content="q")
                self.assertEqual(await submission.wait(),
                                 {"status": "completed", "output": "done"})
                self.assertEqual(executed[0]["arguments"]["blob"], blob)
                # 原事实经 read_artifact 分片可读(内容寻址复核)
                reads = [record for record in self._values(session, "call:")
                         if record["name"] == "read_artifact"]
                self.assertEqual(reads[-1]["status"], "succeeded")
                self.assertEqual(reads[-1]["evidence"]["value"],
                                 {"artifactRef": digest,
                                  "text": serialized[:8].decode("utf-8"),
                                  "nextOffset": 8, "done": False})
                self._assert_arguments_referenced_once(session, raw, blob)
                # 冷重放:标记串形状通过回放校验,历史与视图不变
                await self.server.close()
                self.server = None
                reopened = make_interactive_server(
                    self.data_dir, ScriptProtocol([]), tools=["echo"],
                    registered=[self._blob_tool(executed)],
                    instructions="Chat.")
                self.server = reopened
                restored = reopened.create_session(
                    channel="chat", session_id=session.session_id,
                    principal=PRINCIPAL)
                self.assertEqual(restored.view()["status"], "completed")
                self.assertEqual(restored.messages()["messages"],
                                 session.messages()["messages"])

    async def test_parse_expanded_arguments_over_limit_reject_without_artifact(self):
        executed = []

        def parse(value):
            return {"blob": value["blob"] * 200_000}

        raw = json.dumps({"blob": "x" * 10_000}, ensure_ascii=False,
                         separators=(",", ":"))
        protocol = ScriptProtocol([tool_result(("echo", raw)),
                                   text_result("done")])
        session = await self._interactive(
            protocol, tools=[self._blob_tool(executed, parse=parse)])
        submission = await session.submit(request_id="r1", content="q")
        # parse 扩展超限:不写超限参数文件、不派发,记录未执行事实
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(executed, [])
        terminal = self._values(session, "call:")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("not-executed", "tool-arguments-too-large"))
        artifacts = self.data_dir / "chat" / (session.session_id + ".artifacts")
        self.assertEqual(list(artifacts.glob("*.json")) if artifacts.exists() else [],
                         [])

    async def test_over_limit_arguments_reject_before_dispatch(self):
        executed = []

        def parse(value):
            return {"blob": "shrunk"}

        blob = "z" * (1024 * 1024 + 1)
        raw = json.dumps({"blob": blob}, ensure_ascii=False,
                         separators=(",", ":"))
        protocol = ScriptProtocol([tool_result(("echo", raw)),
                                   text_result("done")])
        session = await self._interactive(
            protocol, tools=[self._blob_tool(executed, parse=parse)])
        submission = await session.submit(request_id="r1", content="q")
        # 原文超限:parse 会缩小也照样在派发前拒绝——不执行;assistant 事实引用化落 artifact
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(executed, [])
        terminal = self._values(session, "call:")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("not-executed", "tool-arguments-too-large"))
        serialized = json.dumps(raw, ensure_ascii=False,
                                separators=(",", ":")).encode("utf-8")
        artifact = (self.data_dir / "chat" /
                    (session.session_id + ".artifacts") /
                    (hashlib.sha256(serialized).hexdigest() + ".json"))
        self.assertEqual(artifact.read_bytes(), serialized)
        for line in self._journal_path(session).read_text(
                encoding="utf-8").splitlines():
            self.assertLessEqual(len(line.encode("utf-8")), 1024 * 1024)

    def _assert_arguments_referenced_once(self, session, raw, blob):
        """全文字只在 artifact 落一次;每条 journal 批次 ≤1MiB。"""
        journal = self._journal_path(session)
        for line in journal.read_text(encoding="utf-8").splitlines():
            self.assertLessEqual(len(line.encode("utf-8")), 1024 * 1024)
        text = journal.read_text(encoding="utf-8")
        self.assertNotIn(blob, text)
        serialized = json.dumps(raw, ensure_ascii=False,
                                separators=(",", ":")).encode("utf-8")
        digest = hashlib.sha256(serialized).hexdigest()
        artifact = (self.data_dir / "chat" /
                    (session.session_id + ".artifacts") / (digest + ".json"))
        self.assertEqual(artifact.read_bytes(), serialized)
        marker = json.dumps({"argumentsRef": digest, "bytes": len(serialized)},
                            ensure_ascii=False, separators=(",", ":"))
        assistant = next(message for message in session.messages()["messages"]
                         if message["role"] == "assistant"
                         and message.get("toolCalls"))
        self.assertEqual(assistant["toolCalls"][0]["arguments"], marker)
        terminal = next(record for record in self._values(session, "call:")
                        if record["name"] == "echo")
        self.assertEqual(terminal["rawArguments"], marker)
        self.assertEqual(terminal["prepared"]["preparedRef"],
                         hashlib.sha256(json.dumps(
                             {"blob": blob}, ensure_ascii=False,
                             separators=(",", ":")).encode("utf-8")).hexdigest())
        attempt = next(record for record in self._values(session, "attempt:")
                       if "toolCalls" in record)
        self.assertEqual(attempt["toolCalls"][0]["arguments"], marker)

    # ---- 装配 -----------------------------------------------------------------

    async def _interactive(self, protocol, tools, authorize=None):
        if self.server is not None:
            await self.server.close()
            self.server = None
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=[tool.name for tool in tools])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=authorize if authorize is not None else (lambda _a: True),
            resolve_credential=lambda _p, _r: "secret", protocol=protocol,
            registered_tools=list(tools))
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def _workflow(self, protocol, advance):
        if self.server is not None:
            await self.server.close()
            self.server = None
        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}},
            initial=lambda content: json.loads(content), advance=advance)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _a: True,
            resolve_credential=lambda _p, _r: "secret", protocol=protocol)
        return self.server.create_session(channel="flow", session_id=str(uuid4()),
                                          principal=PRINCIPAL)


if __name__ == "__main__":
    unittest.main()
