"""Tool layer end-to-end tests (F5): definitions, batches, evidence, receipts."""

import asyncio
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_interactive_channel
from solaris_agent.core.tool.evidence import producer_ref
from solaris_agent.definitions import define_tool

from .test_artifact_continuation import assert_receipt
from .fakes import PROVIDER, PRINCIPAL, make_interactive_server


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


_ECHO_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
                "required": ["word"]}


class BlockingExecute:
    """Host execute double that blocks until the test releases or cancels it."""

    def __init__(self):
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, _context):
        self.started.set()
        await self.release.wait()
        return {"echo": "late"}


class ToolTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-tools-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.executed = []
        self.accesses = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _tool(self, execute=None, to_model=None):
        """One echo tool recording every execution into `self.executed`."""
        def run(context):
            self.executed.append(context)
            if execute is not None:
                return execute(context)
            return {"echo": context["arguments"]["word"]}
        return define_tool(name="echo", description="Echo one word.",
                           parameters=_ECHO_SCHEMA, execute=run, to_model=to_model,
                           sources=["notes"], replay="safe")

    def _authorize(self, tool_decision=True):
        """Allow everything except the tool dispatches the test overrides."""
        def authorize(access):
            self.accesses.append(access)
            if access["action"] in ("execute", "read") and "tool" in access:
                return tool_decision
            return True
        return authorize

    def _create(self, protocol, **assembly):
        self.server = make_interactive_server(self.data_dir, protocol, **assembly)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _changes(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [change for line in path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    def _calls(self, session, name):
        values = [change["value"] for change in self._changes(session)
                  if change["id"].startswith("call:")
                  and change["value"]["name"] == name]
        return values

    def _tool_messages(self, session):
        return [message for message in session.messages()["messages"]
                if message["role"] == "tool"]

    async def _run(self, results, *, tool=True, to_model=None, tool_decision=True,
                   limits=None, execute=None):
        """Submit one input over a scripted protocol; returns protocol and wait."""
        protocol = ScriptProtocol(results)
        session = self._create(protocol,
                               authorize=self._authorize(tool_decision),
                               tools=["echo"] if tool else None,
                               registered=[self._tool(to_model=to_model,
                                                      execute=execute)] if tool else None,
                               limits=limits)
        submission = await session.submit(request_id="r1", content="question")
        return session, protocol, await submission.wait()

    async def test_request_carries_the_frozen_tool_schema(self):
        protocol = ScriptProtocol([text_result("done")])
        session = self._create(protocol, authorize=self._authorize(),
                               tools=["echo"], registered=[self._tool()])
        await (await session.submit(request_id="r1", content="q")).wait()
        specs = protocol.requests[0]["payload"]["tools"]
        self.assertEqual([spec["name"] for spec in specs],
                         ["echo", "read_artifact"])
        self.assertEqual(specs[0]["parameters"], _ECHO_SCHEMA)
        self.assertEqual(specs[0]["description"], "Echo one word.")

    async def test_success_chain_from_call_record_to_next_payload(self):
        session, protocol, view = await self._run(
            [tool_result(("echo", '{"word": "hi"}')), text_result("done")])
        self.assertEqual(view, {"status": "completed", "output": "done"})
        records = self._calls(session, "echo")
        # replay="safe" writes the running fact as the host callback is
        # entered, then the receipt replaces it. Nothing is written before that.
        self.assertEqual([record["status"] for record in records],
                         ["running", "succeeded"])
        terminal = records[-1]
        self.assertEqual(terminal["rawArguments"], '{"word": "hi"}')
        self.assertEqual(terminal["prepared"], {"word": "hi"})
        self.assertEqual(terminal["evidence"], {"value": {"echo": "hi"}})
        self.assertEqual(self.executed[0]["name"], "echo")
        self.assertEqual(self.executed[0]["arguments"], {"word": "hi"})
        receipt = self._tool_messages(session)[0]
        self.assertEqual((receipt["isError"], receipt["callId"], receipt["name"]),
                         (False, "call_0", "echo"))
        self.assertIn('"echo"', receipt["content"])
        messages = protocol.requests[1]["payload"]["messages"]
        self.assertEqual([message["role"] for message in messages],
                         ["system", "user", "assistant", "tool"])
        wire_call = messages[2]["toolCalls"][0]
        self.assertEqual((wire_call["id"], wire_call["name"], wire_call["arguments"]),
                         ("call_0", "echo", '{"word": "hi"}'))
        self.assertEqual(messages[3]["callId"], "call_0")
        self.assertEqual(messages[3]["content"], receipt["content"])
        # 跨进程重开:call 记录与消息回放通过校验,历史不变
        await self.server.close()
        self.server = None
        reopened = make_interactive_server(self.data_dir, ScriptProtocol([]),
                                           authorize=self._authorize(),
                                           tools=["echo"],
                                           registered=[self._tool()])
        self.server = reopened
        restored = reopened.create_session(channel="chat",
                                           session_id=session.session_id,
                                           principal=PRINCIPAL)
        self.assertEqual(restored.view()["status"], "completed")
        self.assertEqual(restored.messages()["messages"],
                         session.messages()["messages"])

    async def test_denied_tool_stays_not_executed_with_zero_external_calls(self):
        session, _protocol, view = await self._run(
            [tool_result(("echo", '{"word": "hi"}')), text_result("done")],
            tool_decision=False)
        # The callback also denies current source reads. The failed call's
        # prepared resource remains in history, so the next model cannot read it.
        self.assertEqual(view, {"status": "failed", "code": "forbidden"})
        self.assertEqual(self.executed, [])
        terminal = self._calls(session, "echo")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("not-executed", "forbidden"))
        with self.assertRaises(ServiceError) as raised:
            session.messages()
        self.assertEqual(raised.exception.code, "forbidden")
        receipt = next(change["value"] for change in self._changes(session)
                       if change["id"].startswith("message:")
                       and change["value"].get("role") == "tool")
        self.assertEqual((receipt["isError"], receipt["content"]),
                         (True, "Tool error: forbidden."))
        tool_accesses = [access for access in self.accesses if "tool" in access]
        # P0-B:授权看到的是 parse 后的 prepared 值,执行使用同一份快照
        self.assertEqual(tool_accesses[0]["tool"],
                         {"name": "echo", "arguments": {"word": "hi"}})
        self.assertEqual(tool_accesses[0]["sources"], ["notes"])

    async def test_unknown_authorization_blocks_the_whole_turn(self):
        def authorize(access):
            self.accesses.append(access)
            if access["action"] == "execute" and "tool" in access:
                return None
            return True
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}'))])
        session = self._create(protocol, authorize=authorize, tools=["echo"],
                               registered=[self._tool()])
        submission = await session.submit(request_id="r1", content="q")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, 1)
        # P0-B:parse 先于授权,raw+prepared 已持久;授权不明即闭合为 not-executed 并配对
        terminal = self._calls(session, "echo")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("not-executed", "authorization-unavailable"))
        self.assertEqual(terminal["prepared"], {"word": "hi"})
        self.assertEqual([message["role"] for message in
                          session.messages()["messages"]],
                         ["user", "assistant", "tool"])
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        # 取消不重写已闭合的调用,历史保持配对
        self.assertEqual((self._calls(session, "echo")[-1]["status"],
                          self._calls(session, "echo")[-1]["error"]["code"]),
                         ("not-executed", "authorization-unavailable"))
        self.assertEqual([message["role"] for message in
                          session.messages()["messages"]],
                         ["user", "assistant", "tool"])

    async def test_end_mixed_with_other_calls_rejects_only_the_end_call(self):
        session, _protocol, view = await self._run(
            [tool_result(("echo", '{"word": "hi"}'),
                         ("end", '{"answer": "final"}')),
             text_result("done")])
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(self.executed[0]["name"], "echo")
        echo = self._calls(session, "echo")[-1]
        end = self._calls(session, "end")[-1]
        self.assertEqual(echo["status"], "succeeded")
        self.assertEqual((end["status"], end["error"]["code"]),
                         ("not-executed", "tool-not-allowed"))
        self.assertNotEqual(view["output"], {"answer": "final"})

    async def test_standalone_end_is_paired_and_does_not_finish_the_turn(self):
        session, _protocol, view = await self._run(
            [tool_result(("end", '{"answer": "final"}')),
             text_result("done")])
        self.assertEqual(view, {"status": "completed", "output": "done"})
        terminal = self._calls(session, "end")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("not-executed", "tool-not-allowed"))
        receipt = self._tool_messages(session)[0]
        self.assertEqual((receipt["isError"], receipt["name"]), (True, "end"))

    async def test_oversized_evidence_becomes_a_readable_artifact(self):
        blob = "x" * 9000
        serialized = json.dumps({"blob": blob}, ensure_ascii=False,
                                separators=(",", ":")).encode()
        reference = hashlib.sha256(serialized).hexdigest()
        read_arguments = json.dumps({"artifactRef": reference, "offset": 0,
                                     "limit": 4})
        session, _protocol, view = await self._run(
            [tool_result(("echo", '{"word": "hi"}')),
             tool_result(("read_artifact", read_arguments)),
             text_result("done")],
            execute=lambda _context: {"blob": blob})
        self.assertEqual(view, {"status": "completed", "output": "done"})
        terminal = self._calls(session, "echo")[-1]
        self.assertEqual(terminal["evidence"],
                         {"artifactRef": reference, "bytes": len(serialized)})
        artifact = (self.data_dir / "chat" /
                    (session.session_id + ".artifacts") / (reference + ".json"))
        self.assertEqual(artifact.read_bytes(), serialized)
        receipt = self._tool_messages(session)[0]
        # 无 to_model 的展示文本是默认分隔符的 JSON,与紧凑序列化的证据字节
        # 不同:展示文本按自己的摘要另存,原证据不动,回执携带 projection 标记。
        display = json.dumps({"blob": blob}, ensure_ascii=False)
        display_digest = hashlib.sha256(display.encode("utf-8")).hexdigest()
        link = terminal["continuation"]
        self.assertEqual(
            link,
            {"p1": producer_ref(session.session_id, terminal["callRef"],
                                "projection"),
             "kind": "projection", "bytes": len(display.encode("utf-8")),
             "digest": display_digest})
        artifacts = (self.data_dir / "chat" /
                     (session.session_id + ".artifacts"))
        self.assertEqual(sorted(path.name for path in artifacts.iterdir()),
                         sorted([reference + ".json",
                                 display_digest + ".json"]))
        self.assertEqual((artifacts / (display_digest + ".json")).read_bytes(),
                         display.encode("utf-8"))
        assert_receipt(self, receipt["content"], display, "projection",
                       link["p1"])
        self.assertLessEqual(len(receipt["content"].encode("utf-8")), 8192)
        read_terminal = self._calls(session, "read_artifact")[-1]
        self.assertEqual(read_terminal["status"], "succeeded")
        self.assertEqual(read_terminal["producerCallRef"], terminal["callRef"])
        self.assertNotIn("continuation", read_terminal)
        self.assertEqual(read_terminal["evidence"]["value"],
                         {"artifactRef": reference, "text": '{"bl',
                          "nextOffset": 4, "done": False})
        read_accesses = [access for access in self.accesses
                         if access["action"] == "read"
                         and access.get("tool", {}).get("name") == "read_artifact"]
        self.assertTrue(read_accesses)
        self.assertEqual(read_accesses[0]["tool"]["name"], "read_artifact")
        producer_reads = [access for access in self.accesses
                          if access["action"] == "read"
                          and access.get("tool", {}).get("name") == "echo"]
        self.assertTrue(producer_reads)
        self.assertEqual(producer_reads[-1]["tool"]["arguments"], {"word": "hi"})
        self.assertIn((["notes"], ["notes"]),
                      [(read["sources"], producer["sources"])
                       for read in read_accesses for producer in producer_reads])

    async def test_tool_budget_exceeded_fails_the_turn(self):
        session, _protocol, view = await self._run(
            [tool_result(("echo", '{"word": "a"}')),
             tool_result(("echo", '{"word": "b"}'))],
            limits={"maxToolCalls": 1})
        self.assertEqual(view, {"status": "failed", "code": "tool-limit"})
        # Only the first batch ran; the exceeded one is refused before it
        # writes a call record or reaches the host.
        self.assertEqual(len(self.executed), 1)
        self.assertEqual([record["status"] for record in self._calls(session, "echo")],
                         ["running", "succeeded"])

    async def test_invalid_arguments_fail_the_call_without_dispatch(self):
        session, _protocol, view = await self._run(
            [tool_result(("echo", '{"word": 5}')), text_result("done")])
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(self.executed, [])
        terminal = self._calls(session, "echo")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("failed", "invalid-arguments"))
        self.assertEqual(self._tool_messages(session)[0]["isError"], True)

    async def test_to_model_projection_shapes_the_model_view_only(self):
        session, _protocol, view = await self._run(
            [tool_result(("echo", '{"word": "hi"}')), text_result("done")],
            to_model=lambda value: f"seen:{value['echo']}")
        self.assertEqual(view, {"status": "completed", "output": "done"})
        receipt = self._tool_messages(session)[0]
        self.assertEqual(receipt["content"], "seen:hi")
        terminal = self._calls(session, "echo")[-1]
        self.assertEqual(terminal["evidence"], {"value": {"echo": "hi"}})

    async def test_cancel_mid_batch_closes_the_call_and_keeps_pairing(self):
        blocker = BlockingExecute()
        tool = define_tool(name="echo", description="Echo one word.",
                           parameters=_ECHO_SCHEMA, execute=blocker)
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   text_result("later")])
        session = self._create(protocol, authorize=self._authorize(), tools=["echo"],
                               registered=[tool])
        first = await session.submit(request_id="r1", content="q")
        await asyncio.wait_for(blocker.started.wait(), 1)
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await first.wait(), {"status": "cancelled"})
        terminal = self._calls(session, "echo")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("failed", "cancelled"))
        receipts = self._tool_messages(session)
        self.assertEqual([(receipt["isError"], receipt["callId"]) for receipt in receipts],
                         [(True, "call_0")])
        second = await session.submit(request_id="r2", content="again")
        self.assertEqual(await second.wait(), {"status": "completed", "output": "later"})
        messages = protocol.requests[1]["payload"]["messages"]
        turn_id = session._journal.records["input:r1"]["turnId"]
        self.assertEqual([message["role"] for message in messages],
                         ["system", "user", "assistant", "tool", "system",
                          "user"])
        self.assertEqual((messages[3]["callId"], messages[3]["isError"]),
                         ("call_0", True))
        self.assertEqual(messages[4], {
            "role": "system",
            "content": (f"停止说明 turnId={turn_id} code=cancelled "
                        "stopReceipts=1")})
        self.assertEqual(messages[5]["content"], "again")

    async def test_restart_mid_batch_recovers_with_paired_receipts(self):
        blocker = BlockingExecute()
        tool = define_tool(name="echo", description="Echo one word.",
                           parameters=_ECHO_SCHEMA, execute=blocker)
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}'))])
        session = self._create(protocol, authorize=self._authorize(), tools=["echo"],
                               registered=[tool])
        first = await session.submit(request_id="r1", content="q")
        await asyncio.wait_for(blocker.started.wait(), 1)
        await self.server.close()
        self.server = None
        reopened = make_interactive_server(self.data_dir, ScriptProtocol(
            [text_result("fresh")]), authorize=self._authorize(), tools=["echo"],
            registered=[tool])
        self.server = reopened
        restored = reopened.create_session(channel="chat",
                                           session_id=session.session_id,
                                           principal=PRINCIPAL)
        self.assertEqual(restored.recover(), True)
        replayed = await restored.submit(request_id="r1", content="q")
        self.assertEqual(await replayed.wait(),
                         {"status": "failed", "code": "result-unknown"})
        terminal = self._calls(restored, "echo")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("failed", "result-unknown"))
        second = await restored.submit(request_id="r2", content="again")
        self.assertEqual(await second.wait(), {"status": "completed", "output": "fresh"})
        page = restored.messages()
        self.assertEqual([message["role"] for message in page["messages"]],
                         ["user", "assistant", "tool", "user", "assistant"])

    async def test_unregistered_tool_name_is_rejected_without_dispatch(self):
        session, _protocol, view = await self._run(
            [tool_result(("nope", "{}")), text_result("done")])
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(self.executed, [])
        records = [change["value"] for change in self._changes(session)
                   if change["id"].startswith("call:")]
        self.assertEqual((records[-1]["status"], records[-1]["error"]["code"]),
                         ("not-executed", "tool-not-allowed"))
        self.assertEqual(records[-1]["rawArguments"], "{}")

    async def test_channel_without_tools_rejects_model_tool_calls(self):
        protocol = ScriptProtocol([tool_result(("echo", "{}"))])
        session = self._create(protocol, authorize=self._authorize())
        submission = await session.submit(request_id="r1", content="q")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "unexpected-tool-call"})
        self.assertEqual("tools" in protocol.requests[0]["payload"], False)

    def test_tool_declaration_validation(self):
        with self.assertRaises(ServiceError) as raised:
            define_tool(name="end", description="d",
                        parameters={"type": "object"}, execute=lambda _c: None)
        self.assertEqual(raised.exception.code, "reserved-tool-name")
        with self.assertRaises(ServiceError) as raised:
            define_tool(name="read_artifact", description="d",
                        parameters={"type": "object"}, execute=lambda _c: None)
        self.assertEqual(raised.exception.code, "reserved-tool-name")
        with self.assertRaises(ServiceError) as raised:
            define_tool(name="recall", description="d",
                        parameters={"type": "object"}, execute=lambda _c: None)
        self.assertEqual(raised.exception.code, "reserved-tool-name")
        with self.assertRaises(ServiceError) as raised:
            define_tool(name="bad tool", description="d",
                        parameters={"type": "object"}, execute=lambda _c: None)
        self.assertEqual(raised.exception.code, "invalid-tool")
        with self.assertRaises(ServiceError) as raised:
            define_tool(name="ok", description="d",
                        parameters={"type": "string"}, execute=lambda _c: None)
        self.assertEqual(raised.exception.code, "invalid-tool")

    def test_channel_and_server_tool_assembly_validation(self):
        from .fakes import FakeProtocol
        tool = self._tool()
        self.server = make_interactive_server(self.data_dir, FakeProtocol(),
                                              tools=["echo"], registered=[tool])
        with self.assertRaises(ServiceError) as raised:
            make_interactive_server(self.data_dir, FakeProtocol(),
                                    tools=["echo"], registered=[])
        self.assertEqual(raised.exception.code, "invalid-channel")
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="x",
            tools=["echo"])
        with self.assertRaises(ServiceError) as raised:
            create_agent_server(data_dir=self.data_dir, channels=[channel],
                                providers=[PROVIDER],
                                authorize=lambda _a: True,
                                resolve_credential=lambda _p, _r: "secret",
                                registered_tools=[tool, tool])
        self.assertEqual(raised.exception.code, "invalid-tool")


def protocol_payload(test, session):
    """The payload of the second model request recorded by the protocol."""
    protocol = test.server  # placeholder replaced below
    raise NotImplementedError(protocol, session)


if __name__ == "__main__":
    unittest.main()
