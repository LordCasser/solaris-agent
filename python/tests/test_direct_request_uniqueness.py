"""同 key 在途直接请求唯一:拒绝先于第二次外部动作,且独立于调查集合。

宿主用原生异步组合同时等待多条直接 `request(key, ...)`。稳定 key 的缓存
条目只在采样完成时与成功 attempt 同批提交,在途期间必然缺失:不做在途登记
时,同 key 的第二条调用会各自派发——双倍计费、两条都拿到正文、后提交者静默
覆盖缓存,且无任何错误表面化。本套件验收的合同镜像调查门:第二条同 key 调用
以 `invalid-workflow-call` 拒绝,先于配置解析、缓存查找与任何派发,不冻结新
请求、不登记 attempt、provider 零调用;原调用在任何退出路径释放 key,完成后
同 key 的顺序调用仍返回缓存正文。在途集合独立于调查集合:不阻塞
`save`/`finish`,不同 key 仍可重叠,`request` 与 `investigate` 的同名 key 互
不干涉。所有场景经真实 advance 入口(workflow 与 loop 同一消费者)驱动。
"""

import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_loop_channel,
                           define_workflow_channel)

from .fakes import PRINCIPAL, PROVIDER
from .test_parallel_investigations import HeldProtocol
from .test_workflow import END_SCHEMA, text_result, tool_result


def held_direct_protocol():
    """One HeldProtocol whose held streams answer plain text, per material."""
    protocol = HeldProtocol()

    async def direct_stream(key, _number):
        protocol.entered[key].set()
        await protocol.release[key].wait()
        yield text_result("direct " + key)

    protocol._stream = direct_stream
    return protocol


class DirectRequestUniquenessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-direct-unique-")
        self.servers = []

    async def asyncTearDown(self):
        for server in self.servers:
            await server.close()
        self.temp.cleanup()

    def create(self, advance, protocol, *, kind="workflow"):
        define = (define_workflow_channel if kind == "workflow"
                  else define_loop_channel)
        options = {"interval_ms": 3600000} if kind == "loop" else {}
        channel = define(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {
                "ask": {"model": "prov/text", "instructions": "Ask."},
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, **options)
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(len(self.servers)),
            channels=[channel],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        self.servers.append(server)
        return server.create_session(channel="flow", session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    async def test_same_key_second_in_flight_call_is_rejected_zero_action(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = held_direct_protocol()
                codes = []

                async def advance(_state, ctx):
                    first = asyncio.create_task(ctx.request("dup", "ask", "K2"))
                    try:
                        await asyncio.wait_for(protocol.entered["K2"].wait(), 1)
                        before = session._journal.path.read_bytes()
                        try:
                            await asyncio.wait_for(
                                ctx.request("dup", "ask", "K2"), .1)
                        except ServiceError as error:
                            codes.append(error.code)
                        except TimeoutError:
                            codes.append("second-request-dispatched")
                        # 被拒调用零外部动作:provider、冻结请求与 attempt
                        # 都没有第二条,日志字节不变。
                        self.assertEqual(len(protocol.requests), 1)
                        self.assertEqual(session._journal.path.read_bytes(),
                                         before)
                    finally:
                        protocol.release["K2"].set()
                    text = await first
                    cached = await ctx.request("dup", "ask", "changed material")
                    self.assertEqual(ctx._active_requests, set())
                    ctx.finish([text, cached])

                session = self.create(advance, protocol, kind=kind)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed",
                    "output": ["direct K2"] * 2})
                self.assertEqual(codes, ["invalid-workflow-call"])
                # 第一条完成后,同 key 的顺序调用走完成缓存,不再派发。
                self.assertEqual(len(protocol.requests), 1)
                references = {key for key in session._journal.records
                              if key.startswith("request:")}
                self.assertEqual(len(references), 1)
                [reference] = references
                suffix = reference[len("request:"):]
                self.assertEqual(
                    {key for key in session._journal.records
                     if key.startswith("attempt:")},
                    {"attempt:" + suffix + ":1"})
                self.assertEqual(
                    session._journal.records["workflow"]["requests"]["dup"],
                    {"status": "completed", "text": "direct K2",
                     "responseRef": suffix})

    async def test_different_keys_overlap_and_cache_independently(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = held_direct_protocol()

                async def advance(_state, ctx):
                    first = asyncio.create_task(ctx.request("k1", "ask", "K2"))
                    second = asyncio.create_task(ctx.request("k2", "ask", "K4"))
                    try:
                        await asyncio.wait_for(asyncio.gather(
                            *(event.wait() for event in
                              protocol.entered.values())), 1)
                        self.assertEqual(len(protocol.requests), 2)
                        protocol.release["K4"].set()
                        late = await asyncio.wait_for(second, 1)
                        # 逆序完成:K4 的缓存条目已提交,K1 仍无条目。
                        entries = session._journal.records["workflow"]["requests"]
                        self.assertEqual(entries["k2"]["text"], "direct K4")
                        self.assertNotIn("k1", entries)
                    finally:
                        for gate in protocol.release.values():
                            gate.set()
                    early = await first
                    self.assertEqual(ctx._active_requests, set())
                    ctx.finish([early, late])

                session = self.create(advance, protocol, kind=kind)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed",
                    "output": ["direct K2", "direct K4"]})
                self.assertEqual(len(protocol.requests), 2)
                entries = session._journal.records["workflow"]["requests"]
                self.assertEqual({key: entry["text"]
                                  for key, entry in entries.items()},
                                 {"k1": "direct K2", "k2": "direct K4"})
                self.assertEqual(
                    len({entry["responseRef"] for entry in entries.values()}), 2)

    async def test_request_and_investigate_same_key_do_not_interfere(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = HeldProtocol()

                async def stream(key, _number):
                    protocol.entered[key].set()
                    await protocol.release[key].wait()
                    if key == "K2":
                        # 直接 request 的材料:纯文本结果。
                        yield text_result("direct shared")
                    else:
                        # 调查的材料:end 候选。
                        yield tool_result(("end", '{"answer": "shared"}'))

                protocol._stream = stream

                async def advance(_state, ctx):
                    direct = asyncio.create_task(
                        ctx.request("shared", "ask", "K2"))
                    probing = asyncio.create_task(
                        ctx.investigate("shared", "probe", "K4"))
                    try:
                        await asyncio.wait_for(asyncio.gather(
                            protocol.entered["K2"].wait(),
                            protocol.entered["K4"].wait()), 1)
                        # 同名 key 落在两个互不读取的集合与持久存储里。
                        self.assertEqual(ctx._active_requests, {"shared"})
                        self.assertEqual(ctx._active_investigations, {"shared"})
                    finally:
                        for gate in protocol.release.values():
                            gate.set()
                    ctx.finish([await direct, (await probing)["answer"]])

                session = self.create(advance, protocol, kind=kind)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed",
                    "output": ["direct shared", "shared"]})
                self.assertEqual(len(protocol.requests), 2)
                workflow = session._journal.records["workflow"]
                self.assertEqual(workflow["requests"]["shared"]["text"],
                                 "direct shared")
                self.assertEqual(
                    workflow["investigations"]["shared"]["candidate"],
                    {"answer": "shared"})


if __name__ == "__main__":
    unittest.main()
