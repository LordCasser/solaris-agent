"""Workflow channel end-to-end tests (F6): checkpoints, investigations, recovery."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, WorkflowContext, create_agent_server,
                           define_tool, define_workflow_channel)

from .fakes import PROVIDER, PRINCIPAL

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
FETCH_SCHEMA = {"type": "object", "properties": {"q": {"type": "string"}},
                "required": ["q"]}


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


class WorkflowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-workflow-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _channel(self, advance, read_output=None, configurations=None):
        return define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": configurations if configurations is not None else {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "tools": ["fetch"], "end": END_SCHEMA},
                "ask": {"model": "prov/text", "instructions": "Ask."},
            }},
            initial=lambda content: json.loads(content), advance=advance,
            read_output=read_output)

    def _fetch_tool(self, execute=None):
        def fetch(context):
            if execute is not None:
                return execute(context)
            return {"data": "D"}
        return define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch)

    def _create(self, protocol, channel, registered=None):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[self._fetch_tool()] if registered is None else registered)
        return self.server.create_session(channel="flow", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _reopen(self, protocol, channel, session_id, registered=None):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[self._fetch_tool()] if registered is None else registered)
        return self.server.create_session(channel="flow", session_id=session_id,
                                          principal=PRINCIPAL)

    def _records(self, session, prefix):
        path = self.data_dir / "flow" / (session.session_id + ".jsonl")
        changes = [change for line in path.read_text(encoding="utf-8").splitlines()
                   for change in json.loads(line)["changes"]]
        return [change["value"] for change in changes
                if change["id"].startswith(prefix)]

    def _ids(self, session, prefix):
        """Distinct journal record ids under one prefix (revisions collapse)."""
        path = self.data_dir / "flow" / (session.session_id + ".jsonl")
        changes = [change for line in path.read_text(encoding="utf-8").splitlines()
                   for change in json.loads(line)["changes"]]
        return {change["id"] for change in changes
                if change["id"].startswith(prefix)}

    def _batch_lines(self, session):
        """Each committed line's change list, in commit order."""
        path = self.data_dir / "flow" / (session.session_id + ".jsonl")
        return [json.loads(line)["changes"]
                for line in path.read_text(encoding="utf-8").splitlines()]

    async def test_two_phase_workflow_saves_each_checkpoint(self):
        seen = []

        def advance(state, ctx):
            seen.append(json.loads(json.dumps(state["saved"])))
            if "2" not in state["saved"]:
                ctx.save({"phase": len(state["saved"]) + 1})
            else:
                ctx.finish({"done": True})

        channel = self._channel(
            advance,
            read_output=lambda output, state: {"output": output,
                                               "question": state["question"]})
        session = self._create(ScriptProtocol([]), channel)
        submission = await session.submit(request_id="r1",
                                          content='{"question": "q"}')
        self.assertEqual(await submission.wait(),
                         {"status": "completed",
                          "output": {"output": {"done": True},
                                     "question": "q"}})
        # advance 每阶段一次,每次都能看到上一阶段保存的结果
        self.assertEqual(seen, [{}, {"1": {"phase": 1}}, {"1": {"phase": 1},
                                                          "2": {"phase": 2}}])
        revisions = self._records(session, "workflow")
        self.assertEqual(len(revisions), 3)
        self.assertEqual(revisions[0]["state"], {"question": "q"})
        self.assertEqual(revisions[-1]["saved"],
                         {"1": {"phase": 1}, "2": {"phase": 2}})
        self.assertEqual(session.view()["kind"], "workflow")
        self.assertEqual(session.view()["status"], "completed")

    async def test_investigate_runs_the_full_tool_chain_to_end(self):
        executed = []
        candidates = []
        call_refs = []

        def fetch(context):
            executed.append(context)
            call_refs.append(context["callRef"])
            return {"data": "D"}

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch)

        async def advance(state, ctx):
            candidate = await ctx.investigate("lookup", "probe", "find the answer")
            candidates.append(candidate)
            facts = ctx.tool_facts(call_refs[0])
            self.assertEqual((facts["name"], facts["status"]), ("fetch", "succeeded"))
            self.assertEqual(facts["prepared"], {"q": "x"})
            self.assertEqual(ctx.read_tool_value(call_refs[0]), {"data": "D"})
            ctx.finish(candidate)

        protocol = ScriptProtocol([
            tool_result(("fetch", '{"q": "x"}')),
            tool_result(("end", '{"answer": "found"}')),
        ])
        session = self._create(protocol, self._channel(advance), registered=[tool])
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "found"}})
        self.assertEqual(candidates, [{"answer": "found"}])
        # 隔离 conversation 已持久化,系统前缀带 end 完成义务,开口为材料消息
        conversations = self._records(session, "conversation:investigation:")
        self.assertEqual(conversations[0]["configuration"], "probe")
        first = protocol.requests[0]["payload"]
        self.assertEqual([message["role"] for message in first["messages"]],
                         ["system", "user"])
        self.assertIn("must call end", first["messages"][0]["content"])
        self.assertEqual(first["messages"][1]["content"], "find the answer")
        self.assertEqual([spec["name"] for spec in first["tools"]],
                         ["fetch", "read_artifact", "end"])
        end_spec = next(spec for spec in first["tools"] if spec["name"] == "end")
        self.assertEqual(end_spec["parameters"], END_SCHEMA)
        # 工具在调查 conversation 上下文里执行,end 候选登记入检查点
        self.assertEqual(len(executed), 1)
        self.assertEqual(executed[0]["channel"], "flow")
        self.assertEqual(executed[0]["conversationId"],
                         conversations[0]["conversationId"])
        calls = self._records(session, "call:")
        self.assertEqual([(call["name"], call["status"]) for call in calls],
                         [("fetch", "running"), ("fetch", "succeeded"),
                          ("end", "running"), ("end", "succeeded")])
        final = self._records(session, "workflow")[-1]
        self.assertEqual(final["investigations"]["lookup"],
                         {"conversationKey": "conversation:investigation:lookup",
                          "status": "completed", "candidate": {"answer": "found"}})
        # 调查对话不属于公开消息面
        with self.assertRaises(ServiceError):
            session.messages()

    async def test_same_key_investigate_returns_the_saved_candidate(self):
        async def advance(state, ctx):
            first = await ctx.investigate("k", "probe", "material")
            second = await ctx.investigate("k", "probe", "different material")
            self.assertEqual(first, second)
            ctx.finish(first)

        protocol = ScriptProtocol([tool_result(("end", '{"answer": "same"}'))])
        session = self._create(protocol, self._channel(advance),
                               registered=[self._fetch_tool()])
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "same"}})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(self._ids(session, "conversation:investigation:"),
                         {"conversation:investigation:k"})
        final = self._records(session, "workflow")[-1]
        self.assertEqual(list(final["investigations"]), ["k"])

    async def test_request_samples_directly_without_tools(self):
        texts = []

        async def advance(state, ctx):
            text = await ctx.request("q1", "ask", "material")
            texts.append(text)
            self.assertEqual(await ctx.request("q1", "ask", "material"), text)
            ctx.finish(text)

        protocol = ScriptProtocol([text_result("direct")])
        session = self._create(protocol, self._channel(advance))
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "direct"})
        self.assertEqual(texts, ["direct"])
        self.assertEqual(protocol.calls, 1)
        payload = protocol.requests[0]["payload"]
        self.assertNotIn("tools", payload)
        self.assertEqual([message["role"] for message in payload["messages"]],
                         ["system", "user"])
        self.assertEqual(payload["messages"][1]["content"], "material")
        final = self._records(session, "workflow")[-1]
        [ref] = [key[len("request:"):] for key in self._ids(session, "request:")]
        # 物理行省略可由 canonical result 复原的 text,只留显式引用。
        self.assertEqual(final["requests"],
                         {"q1": {"status": "completed", "responseRef": ref}})
        # 逻辑值仍是完整条目:采样文本随同批 attempt 一起提交。
        cached = session._journal.records["workflow"]["requests"]["q1"]
        self.assertTrue(ref)
        self.assertEqual(cached, {"status": "completed", "text": "direct",
                                  "responseRef": ref})
        self.assertEqual(session._journal.records["request:" + ref]["result"]["text"],
                         "direct")
        # 同批:缓存条目与本次采样(原 result 修订 + succeeded attempt)一起落盘。
        sampled = next(line for line in self._batch_lines(session)
                       if any(change["id"] == "workflow" for change in line)
                       and any(change["id"].startswith("attempt:") for change in line))
        current = next(change["value"] for change in sampled
                       if change["id"] == "current")
        self.assertEqual({change["id"] for change in sampled},
                         {"request:" + ref, "attempt:" + ref + ":1", "workflow",
                          "current", "node:" + current["head"],
                          "branch:" + current["branchId"]})

    async def test_direct_request_attempt_key_carries_its_number(self):
        """The cache-and-attempt batch writes the numbered attempt id as well.

        A retry keeps its place because the id is `attempt:<ref>:<number>`: a
        second sample of the same frozen request would land under `:2` instead
        of overwriting the first one.
        """
        async def advance(state, ctx):
            ctx.finish(await ctx.request("q1", "ask", "material"))

        protocol = ScriptProtocol([text_result("direct")])
        session = self._create(protocol, self._channel(advance))
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual((await submission.wait())["status"], "completed")
        [ref] = [key[len("request:"):]
                 for key in self._ids(session, "request:")]
        self.assertEqual(self._ids(session, "attempt:"),
                         {"attempt:" + ref + ":1"})
        batches = self._batch_lines(session)
        attempts = [(change["value"]["number"], change["value"]["status"])
                    for line in batches for change in line
                    if change["id"].startswith("attempt:")]
        self.assertEqual(attempts, [(1, "pending"), (1, "succeeded")])
        # 同批:attempt 与稳定 key 缓存一起落盘;pending 登记是它自己的那一批。
        sampled = next(line for line in batches
                       if any(change["id"].startswith("attempt:") for change in line)
                       and any(change["id"] == "workflow" for change in line))
        current = next(change["value"] for change in sampled
                       if change["id"] == "current")
        self.assertEqual({change["id"] for change in sampled},
                         {"request:" + ref, "attempt:" + ref + ":1",
                          "workflow", "current", "node:" + current["head"],
                          "branch:" + current["branchId"]})
        result = session._journal.records["request:" + ref]["result"]
        self.assertEqual(result, {"text": "direct", "stop": "stop",
                                  "blocks": [{"type": "text", "text": "direct"}]})
        self.assertEqual(next(change["value"] for change in sampled
                              if change["id"] == "attempt:" + ref + ":1")
                         ["responseRef"], ref)

    async def test_finish_rejection_fails_the_input(self):
        def read_output(_output, _state):
            raise ValueError("bad candidate")

        async def advance(state, ctx):
            ctx.save({"phase": 1})
            ctx.finish({"answer": "nope"})

        session = self._create(ScriptProtocol([]),
                               self._channel(advance, read_output=read_output))
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "invalid-output"})
        final = self._records(session, "workflow")[-1]
        self.assertEqual(final["saved"], {"1": {"phase": 1}})

    async def test_recovery_resumes_advance_from_the_last_checkpoint(self):
        gate = asyncio.Event()
        saved = asyncio.Event()
        seen = []

        async def advance(state, ctx):
            seen.append(dict(state["saved"]))
            if "1" not in state["saved"]:
                ctx.save({"phase": 1})
                saved.set()
                await gate.wait()
            ctx.finish({"resumed": True})

        session = self._create(ScriptProtocol([]), self._channel(advance))
        submission = await session.submit(request_id="r1", content="{}")
        await asyncio.wait_for(saved.wait(), 1)
        await self.server.close()
        self.server = None
        restored = self._reopen(ScriptProtocol([]), self._channel(advance),
                                session.session_id)
        self.assertEqual(restored.view()["status"], "accepted")
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="{}")
        self.assertEqual(await resumed.wait(),
                         {"status": "completed", "output": {"resumed": True}})
        self.assertEqual(seen, [{}, {"1": {"phase": 1}}])

    async def test_recovery_closes_interrupted_investigations_and_reruns(self):
        blocker = asyncio.Event()
        released = asyncio.Event()
        executions = []

        async def advance(state, ctx):
            candidate = await ctx.investigate("k", "probe", "material")
            ctx.finish(candidate)

        async def fetch(context):
            executions.append(context)
            if len(executions) == 1:
                blocker.set()
                await released.wait()
            return {"data": "D"}

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch)
        first = ScriptProtocol([tool_result(("fetch", '{"q": "x"}'))])
        session = self._create(first, self._channel(advance), registered=[tool])
        submission = await session.submit(request_id="r1", content="{}")
        await asyncio.wait_for(blocker.wait(), 1)
        await self.server.close()
        self.server = None
        # 重启:被打断的调查以 result-unknown 收尾,advance 从检查点续行重建调查
        second = ScriptProtocol([tool_result(("fetch", '{"q": "x"}')),
                                 tool_result(("end", '{"answer": "late"}'))])
        restored = self._reopen(second, self._channel(advance), session.session_id,
                                registered=[tool])
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="{}")
        self.assertEqual(await resumed.wait(),
                         {"status": "completed", "output": {"answer": "late"}})
        fetches = [call for call in self._records(restored, "call:")
                   if call["name"] == "fetch"]
        self.assertEqual([call["status"] for call in fetches],
                         ["running", "failed", "running", "succeeded"])
        self.assertEqual(fetches[1]["error"]["code"], "result-unknown")
        self.assertEqual(fetches[3]["evidence"], {"value": {"data": "D"}})
        final = self._records(restored, "workflow")[-1]
        self.assertEqual(final["investigations"]["k"]["status"], "completed")
        self.assertEqual(final["investigations"]["k"]["candidate"],
                         {"answer": "late"})

    async def test_cancel_mid_investigation_closes_it_with_priority(self):
        blocker = asyncio.Event()
        released = asyncio.Event()
        executions = []

        async def advance(state, ctx):
            candidate = await ctx.investigate("k", "probe", "material")
            ctx.finish(candidate)

        async def fetch(context):
            executions.append(context)
            blocker.set()
            await released.wait()
            return {"data": "D"}

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch)
        session = self._create(ScriptProtocol([tool_result(("fetch", '{"q": "x"}'))]),
                               self._channel(advance), registered=[tool])
        submission = await session.submit(request_id="r1", content="{}")
        await asyncio.wait_for(blocker.wait(), 1)
        # 停止决定与调用闭合同批提交,迟到的候选不能覆盖 cancelled
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        fetches = [call for call in self._records(session, "call:")
                   if call["name"] == "fetch"]
        self.assertEqual(fetches[-1]["status"], "failed")
        self.assertEqual(fetches[-1]["error"]["code"], "cancelled")
        final = self._records(session, "workflow")[-1]
        self.assertEqual(final["investigations"]["k"]["status"], "failed")
        self.assertEqual(final["investigations"]["k"]["code"], "cancelled")
        released.set()

    async def test_completed_workflow_survives_restart_without_rerun(self):
        runs = []

        async def advance(state, ctx):
            runs.append(dict(state["saved"]))
            ctx.finish({"done": True})

        session = self._create(ScriptProtocol([]), self._channel(advance))
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"done": True}})
        await self.server.close()
        self.server = None
        restored = self._reopen(ScriptProtocol([]), self._channel(advance),
                                session.session_id)
        replayed = await restored.submit(request_id="r1", content="{}")
        self.assertEqual(await replayed.wait(),
                         {"status": "completed", "output": {"done": True}})
        self.assertEqual(runs, [{}])
        self.assertEqual(restored.view()["status"], "completed")

    async def test_advance_error_fails_the_input(self):
        async def advance(state, ctx):
            ctx.save({"phase": 1})
            raise ValueError("host bug")

        session = self._create(ScriptProtocol([]), self._channel(advance))
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "internal-error"})
        final = self._records(session, "workflow")[-1]
        self.assertEqual(final["saved"], {"1": {"phase": 1}})

    async def test_investigating_without_an_end_schema_is_rejected(self):
        async def advance(state, ctx):
            await ctx.investigate("k", "ask", "material")

        session = self._create(ScriptProtocol([]), self._channel(advance))
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "missing-end-schema"})

    async def test_toolless_investigation_still_offers_end(self):
        """无用户工具的调查仍必须装配 end(完成只能经 end 达成)。"""
        async def advance(state, ctx):
            candidate = await ctx.investigate("k", "bare", "material")
            ctx.finish(candidate)

        # 省略 tools 会继承已注册的 fetch;显式空名单才是无用户工具。
        configurations = {
            "bare": {"model": "prov/text", "instructions": "Bare.",
                     "tools": [], "end": END_SCHEMA}}
        protocol = ScriptProtocol([tool_result(("end", '{"answer": "ok"}'))])
        session = self._create(protocol, self._channel(advance,
                                                       configurations=configurations))
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "ok"}})
        self.assertEqual([spec["name"] for spec in protocol.requests[0]["payload"]["tools"]],
                         ["read_artifact", "end"])

    async def test_plain_text_stop_feeds_back_until_end(self):
        async def advance(state, ctx):
            candidate = await ctx.investigate("k", "probe", "material")
            ctx.finish(candidate)

        protocol = ScriptProtocol([text_result("not done yet"),
                                   tool_result(("end", '{"answer": "ok"}'))])
        session = self._create(protocol, self._channel(advance),
                               registered=[self._fetch_tool()])
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "ok"}})
        self.assertEqual(protocol.calls, 2)
        second = protocol.requests[1]["payload"]["messages"]
        self.assertEqual([message["role"] for message in second],
                         ["system", "user", "assistant", "user"])
        self.assertEqual(second[2]["content"], "not done yet")
        self.assertIn("end was not called", second[3]["content"])

    def test_workflow_channel_declaration_validation(self):
        def advance(_state, _ctx):
            return None

        with self.assertRaises(ServiceError) as raised:
            self._channel(advance, configurations={})
        self.assertEqual(raised.exception.code, "invalid-channel")
        with self.assertRaises(ServiceError) as raised:
            self._channel(advance, configurations={
                "probe": {"model": "prov/text", "instructions": "x",
                          "end": {"type": "string"}}})
        self.assertEqual(raised.exception.code, "invalid-channel")
        with self.assertRaises(ServiceError) as raised:
            define_workflow_channel(name="flow", version="1",
                                    execute={"configurations": {
                                        "ask": {"model": "prov/text",
                                                "instructions": "x"}}},
                                    initial=lambda content: content, advance=None)
        self.assertEqual(raised.exception.code, "invalid-channel")
        with self.assertRaises(ServiceError) as raised:
            self._channel(advance, read_output="not callable")
        self.assertEqual(raised.exception.code, "invalid-read-output")
        channel = self._channel(advance)
        self.assertEqual(channel.kind, "workflow")
        self.assertEqual(sorted(channel.execute["configurations"]),
                         ["ask", "probe"])
        self.assertTrue(issubclass(WorkflowContext, object))


if __name__ == "__main__":
    unittest.main()
