"""P1 second-batch regressions: the nine F5/F6 review findings.

每一节对应 review 的一项:
1. read_artifact 双资格授权,unknown → blocked(不误译为 failed);
2. 证据读取带 sources,workflow 事实读取带 tool+sources 且归属绑定本 submission 树;
3. read_artifact 不可前进分片对齐字符边界;
4. workflow save/finish 复查停止/期限/授权;
5. request 崩溃窗口:attempt 与稳定 key 缓存同批,恢复不重采样;
6. 内联证据经 to_model 放大 → 截断标记补 artifactRef 且可读回;
7. end 终态补 evidence(结构化候选)、interactive end 参数经 read_output 校验;
8. call error 补 message;
9. workflow 预算:limits.maxModelCalls / maxToolCalls → 调查 failed/model-limit|tool-limit。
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
WORD_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
               "required": ["word"]}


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


class P1BTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-p1b-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.accesses = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    # ---- 通用读取 ------------------------------------------------------------

    def _journal(self, session, channel="chat"):
        return self.data_dir / channel / (session.session_id + ".jsonl")

    def _values(self, session, prefix, channel="chat"):
        return [change["value"]
                for line in self._journal(session, channel)
                .read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]
                if change["id"].startswith(prefix)]

    def _batches(self, session, channel="chat"):
        """Each committed journal line's change list, in commit order."""
        return [json.loads(line)["changes"]
                for line in self._journal(session, channel)
                .read_text(encoding="utf-8").splitlines()]

    def _calls(self, session, name, channel="chat"):
        return [record for record in self._values(session, "call:", channel)
                if record["name"] == name]

    def _scripted_tool(self, value=None, sources=None, to_model=None):
        def execute(_context):
            return {"blob": "x" * 9000} if value is None else value
        return define_tool(name="echo", description="Echo.", parameters=WORD_SCHEMA,
                           execute=execute, sources=sources, to_model=to_model)

    async def _interactive(self, protocol, tools, authorize=None, read_output=None,
                           limits=None):
        if self.server is not None:
            await self.server.close()
            self.server = None
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=[tool.name for tool in tools], read_output=read_output,
            limits=limits)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=authorize if authorize is not None else (lambda _a: True),
            resolve_credential=lambda _p, _r: "secret", protocol=protocol,
            registered_tools=list(tools))
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def _workflow(self, protocol, advance, tools=(), limits=None,
                        authorize=None, read_output=None):
        if self.server is not None:
            await self.server.close()
            self.server = None
        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "tools": [tool.name for tool in tools], "end": END_SCHEMA}}},
            initial=lambda content: json.loads(content), advance=advance,
            limits=limits, read_output=read_output)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=authorize if authorize is not None else (lambda _a: True),
            resolve_credential=lambda _p, _r: "secret", protocol=protocol,
            registered_tools=list(tools))
        return self.server.create_session(channel="flow", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _read_accesses(self):
        return [access for access in self.accesses if access["action"] == "read"]

    async def _artifact(self, value):
        """Persist one value as this session's artifact; return (ref, bytes)."""
        from solaris_agent.core.tool import evidence
        data = evidence.serialize(value)
        return hashlib.sha256(data).hexdigest(), data

    def _plant(self, session, value):
        """Write one artifact into the session's own directory, outside any call.

        The file is readable on disk, so only the conversation's ownership
        check can keep it out of reach — which is what these regressions
        measure.
        """
        from solaris_agent.core.tool import evidence
        data = evidence.serialize(value)
        reference = hashlib.sha256(data).hexdigest()
        directory = self.data_dir / "chat" / (session.session_id + ".artifacts")
        evidence._write_artifact(directory, reference, data)
        return reference

    # ---- 1: read_artifact 双资格授权,unknown → blocked -------------------------

    async def test_read_artifact_checks_reader_then_original_producer(self):
        tool = self._scripted_tool(sources=["notes"])
        dispatch_reads = []

        def allow(access):
            self.accesses.append(access)
            if (access["action"] == "read"
                    and access.get("tool", {}).get("name") == "read_artifact"
                    and self._calls(session, "read_artifact")[-1]["status"] == "running"):
                dispatch_reads.append(access)
            return True

        reference, _data = await self._artifact({"blob": "x" * 9000})
        read_arguments = json.dumps({"artifactRef": reference, "offset": 0,
                                     "limit": 8})
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   tool_result(("read_artifact", read_arguments)),
                                   text_result("done")])
        session = await self._interactive(protocol, [tool], authorize=allow)
        self.assertEqual(await (await session.submit(request_id="r1", content="q"))
                         .wait(), {"status": "completed", "output": "done"})
        # The reader operation and its original producer each authorize once
        # while the reader call is running. History reads are separate.
        self.assertEqual(len(dispatch_reads), 1)
        self.assertEqual(dispatch_reads[0]["tool"]["arguments"],
                         self._calls(session, "read_artifact")[-1]["prepared"])
        producer_reads = [access for access in self.accesses
                          if access["action"] == "read"
                          and access.get("tool", {}).get("name") == "echo"
                          and access["tool"]["arguments"] == {"word": "hi"}]
        self.assertTrue(producer_reads)
        self.assertTrue(any(access["sources"] == ["notes"]
                            for access in producer_reads))

    async def test_read_artifact_unknown_authorization_blocks_the_turn(self):
        tool = self._scripted_tool()

        def unknown(access):
            if (access["action"] == "read"
                    and access.get("tool", {}).get("name") == "read_artifact"):
                return None
            return True

        reference, _data = await self._artifact({"blob": "x" * 9000})
        read_arguments = json.dumps({"artifactRef": reference, "offset": 0,
                                     "limit": 8})
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   tool_result(("read_artifact", read_arguments)),
                                   text_result("after")])
        session = await self._interactive(protocol, [tool], authorize=unknown)
        submission = await session.submit(request_id="r1", content="q")
        # 授权不明 → 整 turn blocked,不误译为 failed,也不继续采样
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, 2)
        terminal = self._calls(session, "read_artifact")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("not-executed", "authorization-unavailable"))
        # 该调用已配对闭合,历史不悬空
        refs = {message["callRef"] for message in session._messages
                if message["role"] == "tool"}
        self.assertIn(terminal["callRef"], refs)
        with self.assertRaises(ServiceError) as raised:
            session._history()
        self.assertEqual(raised.exception.code, "authorization-unavailable")

    # ---- 2: 证据读取带 sources;workflow 事实读取带 tool+sources 且归属绑定 -----

    async def test_arguments_that_merely_look_like_a_reference_do_not_grant_reads(
            self):
        """普通参数里带 argumentsRef 键不会让它指向的 artifact 变为可读。"""
        protocol = ScriptProtocol([])
        session = await self._interactive(
            protocol, [self._scripted_tool(value={"k": "v"})])
        # artifact 已落在本 session 目录里(纯归属核对才能挡住)
        target = self._plant(session, {"secret": "y" * 9000})
        # echo 的参数恰好携带一个 argumentsRef 形状的值(不是运行时写的标记)
        lookalike = json.dumps({"word": "hi", "argumentsRef": target, "bytes": 100},
                               separators=(",", ":"))
        read_arguments = json.dumps({"artifactRef": target, "offset": 0, "limit": 8})
        protocol._results = [tool_result(("echo", lookalike)),
                             tool_result(("read_artifact", read_arguments)),
                             text_result("done")]
        self.assertEqual(await (await session.submit(request_id="r1", content="q"))
                         .wait(), {"status": "completed", "output": "done"})
        terminal = self._calls(session, "read_artifact")[-1]
        self.assertEqual((terminal["status"], terminal["error"]["code"]),
                         ("failed", "artifact-not-found"))

    async def test_evidence_read_carries_the_producing_tools_sources(self):
        tool = self._scripted_tool(sources=["notes"])
        dispatch_reads = []

        def authorize(access):
            self.accesses.append(access)
            if (access["action"] == "read"
                    and access.get("tool", {}).get("name") == "read_artifact"
                    and self._calls(session, "read_artifact")[-1]["status"] == "running"):
                dispatch_reads.append(access)
            return True

        reference, _data = await self._artifact({"blob": "x" * 9000})
        read_arguments = json.dumps({"artifactRef": reference, "offset": 0,
                                     "limit": 8})
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   tool_result(("read_artifact", read_arguments)),
                                   text_result("done")])
        session = await self._interactive(protocol, [tool], authorize=authorize)
        self.assertEqual(await (await session.submit(request_id="r1", content="q"))
                         .wait(), {"status": "completed", "output": "done"})
        read = dispatch_reads[0]
        # design-f5:证据后续读取 action='read' 同 sources
        self.assertEqual(read["sources"], ["notes"])
        self.assertEqual(read["tool"]["name"], "read_artifact")

    async def test_workflow_fact_read_is_bound_to_its_own_submission(self):
        call_refs = []

        def fetch(context):
            call_refs.append(context["callRef"])
            return {"secret": "S"}

        tool = define_tool(name="fetch", description="Fetch.", parameters=WORD_SCHEMA,
                           execute=fetch, sources=["private"])
        seen = []

        async def advance(_state, ctx):
            await ctx.investigate("A", "probe", "material-A")
            facts = ctx.tool_facts(call_refs[0])
            seen.append(("facts", facts["name"], facts["status"]))
            seen.append(("value", ctx.read_tool_value(call_refs[0])))
            ctx.finish({"answer": "ok"})

        def authorize(access):
            self.accesses.append(access)
            return True

        protocol = ScriptProtocol([tool_result(("fetch", '{"word": "x"}')),
                                   tool_result(("end", '{"answer": "A"}'))])
        session = await self._workflow(protocol, advance, tools=[tool],
                                       authorize=authorize)
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "ok"}})
        self.assertEqual(seen[0], ("facts", "fetch", "succeeded"))
        self.assertEqual(seen[1], ("value", {"secret": "S"}))
        # 事实读取的 access 带 tool+sources(不再是不带来源的裸 read)
        fact_reads = [access for access in self._read_accesses() if "tool" in access]
        self.assertTrue(fact_reads)
        self.assertEqual(fact_reads[0]["sources"], ["private"])

    async def test_fact_read_rejects_a_call_outside_its_own_submission(self):
        """归属绑定:相同 callRef 形状但属于别的 input/turn 一律不可寻址。

        A workflow session admits one input, so a foreign call is built the way
        the replayed projection would hold one: same session, other request.
        """
        from solaris_agent import WorkflowContext

        class StubSession:
            channel = type("C", (), {"read_output": None})()

            def __init__(self, calls, turns):
                self._calls = calls
                self._turns = turns
                self._workflow = {"state": {}, "saved": {}, "investigations": {},
                                  "requests": {}}
                self.reads = []

            def _input_settled(self, _request_id):
                return False

            def _check(self, action):
                self.reads.append({"action": action})

            def _check_tool(self, action, tool):
                self.reads.append({"action": action, "tool": tool})

        own = {"callRef": "own", "name": "fetch", "status": "succeeded",
               "requestId": "r1", "turnId": "t1", "prepared": {"word": "a"}}
        foreign_call = {"callRef": "foreign", "name": "fetch", "status": "succeeded",
                        "requestId": "other-input", "turnId": "t2",
                        "prepared": {"word": "b"}}
        session = StubSession({"own": own, "foreign": foreign_call},
                              {"t1": {"turnId": "t1", "requestId": "r1"},
                               "t2": {"turnId": "t2", "requestId": "other-input"}})
        context = WorkflowContext(session, object(), {"requestId": "r1"})
        # 本 submission 的调用可读
        self.assertEqual(context.tool_facts("own")["name"], "fetch")
        for read in (context.tool_facts, context.read_tool_value):
            with self.assertRaises(ServiceError) as raised:
                read("foreign")
            self.assertEqual(raised.exception.code, "invalid-workflow-call")
        # 被拒的读取连授权都不该发起
        self.assertEqual([entry for entry in session.reads
                          if entry.get("tool", {}).get("name") == "fetch"
                          and entry["tool"].get("arguments") == {"word": "b"}], [])

    # ---- 3: 不可前进分片 -----------------------------------------------------

    async def test_read_artifact_always_advances_on_multibyte_content(self):
        from solaris_agent.core.tool import evidence, read_artifact
        data = evidence.serialize({"blob": "aあいbc"})
        reference = hashlib.sha256(data).hexdigest()

        class Journal:
            path = str(self.data_dir / "chat" / "probe.jsonl")

        class Carrier:
            _journal = Journal()

        carrier = Carrier()
        evidence._write_artifact(evidence.artifacts_dir(carrier), reference, data)
        for offset in range(len(data) + 1):
            for limit in (1, 2, 3, 4):
                try:
                    page = await read_artifact.run(
                        carrier, {"artifactRef": reference, "offset": offset,
                                  "limit": limit}, {reference})
                except ServiceError as error:
                    # 预算装不下一个完整字符:明确报错,不返回空成功分页
                    self.assertEqual(error.code, "invalid-arguments")
                    continue
                self.assertNotEqual((page["text"], page["done"]), ("", False),
                                    f"offset={offset} limit={limit} 停在原地")
                if not page["done"]:
                    self.assertGreater(page["nextOffset"], offset)

    # ---- 4: save/finish 复查停止、期限、授权 ---------------------------------

    async def test_save_and_finish_recheck_authorization(self):
        def authorize(access):
            if access["action"] == "execute":
                return False
            return True

        def advance(_state, ctx):
            ctx.save({"phase": 1})
            ctx.finish({"answer": "nope"})

        session = await self._workflow(ScriptProtocol([]), advance,
                                       authorize=authorize)
        submission = await session.submit(request_id="r1", content="{}")
        # 撤权后 save 不得推进检查点,连接收都不发生
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "forbidden"})
        revisions = self._values(session, "workflow", channel="flow")
        self.assertEqual(revisions[-1]["saved"], {})

    async def test_save_and_finish_recheck_the_deadline(self):
        """An expired input cannot commit a phase or a final result."""
        from solaris_agent import WorkflowContext

        class StubSession:
            """The minimal session surface the context's rechecks read."""
            channel = type("C", (), {"read_output": None})()

            def __init__(self):
                self._workflow = {"state": {}, "saved": {}, "investigations": {},
                                  "requests": {}}
                self.commits = []
                self.completed = []

            def _input_settled(self, _request_id):
                return False

            def _check(self, _action):
                return None

            def _commit_workflow(self, changed):
                self.commits.append(changed)

            def _complete_input(self, _submission, _record, output):
                self.completed.append(output)

        session = StubSession()
        record = {"requestId": "r1", "deadlineAt": "2000-01-01T00:00:00+00:00"}
        context = WorkflowContext(session, object(), record)
        with self.assertRaises(ServiceError) as raised:
            context.save({"phase": 1})
        self.assertEqual(raised.exception.code, "deadline")
        with self.assertRaises(ServiceError) as raised:
            context.finish({"answer": "late"})
        self.assertEqual(raised.exception.code, "deadline")
        # 期限已到:检查点未推进,输入也未完成
        self.assertEqual((session.commits, session.completed), ([], []))

    async def test_save_and_finish_stop_after_a_saved_stop_decision(self):
        gate = asyncio.Event()
        entered = asyncio.Event()

        async def advance(_state, ctx):
            entered.set()
            await gate.wait()
            ctx.save({"phase": "late"})
            ctx.finish({"answer": "late"})

        session = await self._workflow(ScriptProtocol([]), advance)
        submission = await session.submit(request_id="r1", content="{}")
        await asyncio.wait_for(entered.wait(), 1)
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        gate.set()
        await submission.wait()
        # 停止之后到达的 save/finish 不得推进检查点或写 completed
        revisions = self._values(session, "workflow", channel="flow")
        self.assertEqual(revisions[-1]["saved"], {})
        self.assertEqual(session.view()["status"], "cancelled")

    # ---- 5: request 崩溃窗口不重采样 -----------------------------------------

    async def test_direct_request_cache_commits_with_its_attempt(self):
        samples = []
        saved = asyncio.Event()
        hold = asyncio.Event()

        async def advance(state, ctx):
            if "1" not in state["saved"]:
                samples.append(await ctx.request("q1", "probe"))
                ctx.save({"phase": 1})
                saved.set()
                await hold.wait()
                return
            samples.append(await ctx.request("q1", "probe"))
            ctx.finish({"answer": "done"})

        first = ScriptProtocol([text_result("first-sample")])
        session = await self._workflow(first, advance)
        await session.submit(request_id="r1", content="{}")
        await asyncio.wait_for(saved.wait(), 1)
        batches = self._batches(session, "flow")
        sampled = [batch for batch in batches
                   if any(change["id"].startswith("attempt:")
                          and change["value"].get("status") == "succeeded"
                          for change in batch)]
        self.assertEqual(len(sampled), 1)
        # 崩溃窗口:attempt 与稳定 key 缓存必须落在同一批,否则恢复后会重采样
        ids = {change["id"] for change in sampled[0]}
        self.assertIn("workflow", ids)
        revision = next(change["value"] for change in sampled[0]
                        if change["id"] == "workflow")
        ref = next(change["value"] for change in sampled[0]
                   if change["id"].startswith("attempt:"))["responseRef"]
        # 物理行省略可由 canonical result 复原的 text,只留显式引用。
        self.assertEqual(revision["requests"],
                         {"q1": {"status": "completed", "responseRef": ref}})
        # 逻辑值仍是完整条目:采样文本与 attempt 同批提交。
        self.assertEqual(session._journal.records["workflow"]["requests"]["q1"],
                         {"status": "completed", "text": "first-sample",
                          "responseRef": ref})

        # 模拟崩溃:两条事实已同批持久,进程在下一阶段前消失
        await self.server.close()
        self.server = None
        replay = ScriptProtocol([])
        await self._workflow(replay, advance)
        restored = self.server.create_session(channel="flow",
                                              session_id=session.session_id,
                                              principal=PRINCIPAL)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="{}")
        self.assertEqual(await resumed.wait(),
                         {"status": "completed", "output": {"answer": "done"}})
        # 恢复沿用已保存的采样结果,不再发起模型请求
        self.assertEqual(replay.calls, 0)
        self.assertEqual(samples, ["first-sample", "first-sample"])

    # ---- 6: 内联证据放大补 artifactRef ---------------------------------------

    async def test_expanding_projection_materializes_a_readable_artifact(self):
        def to_model(_value):
            return "D" * 20000

        tool = self._scripted_tool(value={"k": "v"}, to_model=to_model)
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   text_result("done")])
        session = await self._interactive(protocol, [tool])
        self.assertEqual(await (await session.submit(request_id="r1", content="q"))
                         .wait(), {"status": "completed", "output": "done"})
        terminal = self._calls(session, "echo")[-1]
        # 证据本身仍是内联小值
        self.assertEqual(terminal["evidence"], {"value": {"k": "v"}})
        receipt = next(message for message in session.messages()["messages"]
                       if message["role"] == "tool")
        self.assertIn("[truncated", receipt["content"])
        self.assertIn("artifactRef=", receipt["content"])
        reference = receipt["content"].rsplit("artifactRef=", 1)[1].rstrip("]")
        artifact = (self.data_dir / "chat" / (session.session_id + ".artifacts")
                    / (reference + ".json"))
        # 标记里的引用真实可读,内容就是原值
        self.assertEqual(json.loads(artifact.read_text(encoding="utf-8")),
                         {"k": "v"})

    # ---- 7: end 补 evidence;interactive end 参数校验 -------------------------

    async def test_end_call_saves_its_candidate_as_evidence(self):
        async def advance(_state, ctx):
            candidate = await ctx.investigate("k", "probe", "material")
            ctx.finish(candidate)

        protocol = ScriptProtocol([tool_result(("end", '{"answer": "found"}'))])
        session = await self._workflow(protocol, advance)
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "found"}})
        end_call = self._calls(session, "end", channel="flow")[-1]
        self.assertEqual(end_call["status"], "succeeded")
        self.assertEqual(end_call["evidence"], {"value": {"answer": "found"}})

    async def test_interactive_end_arguments_pass_the_read_output_validator(self):
        def read_output(output, _content):
            if not isinstance(output.get("answer"), str):
                raise ServiceError("invalid-output")
            return {"checked": output["answer"]}

        protocol = ScriptProtocol([tool_result(("end", '{"answer": 5}')),
                                   tool_result(("end", '{"answer": "ok"}'))])
        session = await self._interactive(protocol, [self._scripted_tool()],
                                          read_output=read_output)
        submission = await session.submit(request_id="r1", content="q")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"checked": "ok"}})
        ends = self._calls(session, "end")
        # 首次 end 参数未过校验:failed 不完成,模型按原额度纠正
        self.assertEqual((ends[0]["status"], ends[0]["error"]["code"]),
                         ("failed", "invalid-output"))
        self.assertEqual(ends[-1]["status"], "succeeded")

    async def test_interactive_end_requires_a_json_object_without_read_output(self):
        protocol = ScriptProtocol([tool_result(("end", '["not", "an", "object"]')),
                                   tool_result(("end", '{"answer": "ok"}'))])
        session = await self._interactive(protocol, [self._scripted_tool()])
        submission = await session.submit(request_id="r1", content="q")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "ok"}})
        ends = self._calls(session, "end")
        self.assertEqual((ends[0]["status"], ends[0]["error"]["code"]),
                         ("failed", "invalid-arguments"))

    # ---- 8: call error 补 message --------------------------------------------

    async def test_call_errors_carry_a_message_next_to_the_code(self):
        def deny(access):
            return not (access["action"] == "execute" and "tool" in access)

        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   text_result("done")])
        session = await self._interactive(protocol, [self._scripted_tool()],
                                          authorize=deny)
        await (await session.submit(request_id="r1", content="q")).wait()
        terminal = self._calls(session, "echo")[-1]
        self.assertEqual(terminal["error"]["code"], "forbidden")
        self.assertIsInstance(terminal["error"]["message"], str)
        self.assertIn("forbidden", terminal["error"]["message"])
        receipt = next(message for message in session.messages()["messages"]
                       if message["role"] == "tool")
        self.assertEqual(receipt["content"], terminal["error"]["message"])

    # ---- 9: workflow 预算 ----------------------------------------------------

    async def test_investigation_model_budget_bounds_the_correction_loop(self):
        async def advance(_state, ctx):
            await ctx.investigate("k", "probe", "material")

        protocol = ScriptProtocol([text_result("no end yet")] * 5)
        session = await self._workflow(protocol, advance,
                                       limits={"maxModelCalls": 2})
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "model-limit"})
        # 上限生效:模型调用不超过声明值,纠正循环不再无界
        self.assertEqual(protocol.calls, 2)

    async def test_investigation_tool_budget_bounds_a_tool_loop(self):
        def fetch(_context):
            return {"secret": "S"}

        tool = define_tool(name="fetch", description="Fetch.", parameters=WORD_SCHEMA,
                           execute=fetch)
        calls = []

        async def advance(_state, ctx):
            calls.append(await ctx.investigate("k", "probe", "material"))

        protocol = ScriptProtocol([tool_result(("fetch", '{"word": "a"}')),
                                   tool_result(("fetch", '{"word": "b"}')),
                                   tool_result(("end", '{"answer": "late"}'))])
        session = await self._workflow(protocol, advance, tools=[tool],
                                       limits={"maxToolCalls": 1})
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "tool-limit"})
        # 声明上限生效:第二批在派发前就失败,只完成了一次取证
        fetches = [call for call in self._values(session, "call:", "flow")
                   if call["name"] == "fetch"]
        self.assertEqual([call["status"] for call in fetches],
                         ["running", "succeeded"])
        self.assertEqual(protocol.calls, 2)

    def test_workflow_limits_declaration_validation(self):
        with self.assertRaises(ServiceError) as raised:
            define_workflow_channel(
                name="flow", version="1",
                execute={"configurations": {"p": {"model": "prov/text",
                                                  "instructions": "P."}}},
                initial=lambda content: json.loads(content),
                advance=lambda state, ctx: None,
                limits={"maxPhases": 2})
        self.assertEqual(raised.exception.code, "invalid-limits")
        with self.assertRaises(ServiceError) as raised:
            define_workflow_channel(
                name="flow", version="1",
                execute={"configurations": {"p": {"model": "prov/text",
                                                  "instructions": "P."}}},
                initial=lambda content: json.loads(content),
                advance=lambda state, ctx: None,
                limits={"maxModelCalls": 0})
        self.assertEqual(raised.exception.code, "invalid-limits")


if __name__ == "__main__":
    unittest.main()