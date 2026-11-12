"""Dispatch-window material recheck (D4): one frozen-History recheck in the round.

After the frozen History's round-start authorization, the round still runs
host callbacks that may re-enter the business and revoke a source's current
read right: the execute authorization, credential resolution and, when it
applies, compaction. `run_round` rechecks the same frozen history once after
the last host callback and before the attempt exists, through the same
recheck entry the compaction adoption uses. An explicit denial fails the
round through the existing revocation path with zero provider calls; an
unconfirmable decision keeps the blocked mapping; an allowed window leaves
the previous behavior untouched. The summary attempts own the same window
per send (B4): every summary dispatch rechecks the same frozen history after
its last host callback and before the attempt exists, so a revoked basis
never reaches the provider.
"""

import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel
from solaris_agent.definitions import define_tool

from .fakes import PROVIDER, PRINCIPAL
from .test_compaction_trigger import (PROVIDER as COMPACT_PROVIDER, QUESTION,
                                      REPLY, SUMMARY, ScriptedProtocol)
from .test_tools import ScriptProtocol, text_result, tool_result

_ECHO_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
                "required": ["word"]}


class DispatchMaterialWindowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-window-")
        self.servers = []
        self.executed = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def _tool(self):
        """One echo tool with a source, recording every execution."""
        def run(context):
            self.executed.append(context)
            return {"echo": context["arguments"]["word"]}
        return define_tool(name="echo", description="Echo one word.",
                           parameters=_ECHO_SCHEMA, execute=run,
                           sources=["notes"], replay="safe")

    def _create(self, protocol, *, authorize, resolve_credential=None,
                provider=PROVIDER, tools=("echo",)):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.", tools=list(tools) if tools else None)
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(uuid4()), channels=[channel],
            providers=[provider], authorize=authorize,
            resolve_credential=resolve_credential
            if resolve_credential is not None else
            (lambda _principal, _ref: "secret"),
            protocol=protocol,
            registered_tools=[self._tool()] if tools else None)
        self.servers.append(server)
        return server.create_session(channel="chat", session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    def _gate(self, *, flip, arm_at=2, verdict=False, plain_read=False):
        """Stateful host decisions that arm during round two.

        `flip` names the host callback whose round-two entry revokes the echo
        tool's source read right (the dispatch-level execute check, or the
        credential resolution). `verdict=False` denies explicitly; None
        reports the current decision unavailable. `plain_read` also denies
        action-level reads, which is the only shape compaction's adoption
        recheck asks on a tool-free history.
        """
        state = {"rounds": 0, "revoked": False, "denied": 0, "secrets": []}
        accesses = []

        def revoke():
            state["rounds"] += 1
            if state["rounds"] >= arm_at:
                state["revoked"] = True

        def authorize(access):
            accesses.append((access["action"],
                             (access.get("tool") or {}).get("name")))
            if flip == "execute" and access["action"] == "execute" \
                    and "tool" not in access:
                revoke()
            if access["action"] == "read" and state["revoked"] and (
                    (access.get("tool") or {}).get("name") == "echo"
                    or (plain_read and "tool" not in access)):
                state["denied"] += 1
                return verdict
            return True

        def resolve_credential(principal, reference):
            if flip == "credential":
                revoke()
            state["secrets"].append(reference)
            return "secret"

        return state, accesses, authorize, resolve_credential

    def _echo_reads(self, accesses):
        return [index for index, (action, tool) in enumerate(accesses)
                if (action, tool) == ("read", "echo")]

    def _attempts(self, session):
        return [key for key in session._journal.records
                if key.startswith("attempt:")]

    async def _submit(self, session, request_id, content="q"):
        return await (await session.submit(request_id=request_id,
                                           content=content)).wait()

    async def test_execute_callback_revocation_fails_before_dispatch(self):
        state, accesses, authorize, _ = self._gate(flip="execute")
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   text_result("never")])
        session = self._create(protocol, authorize=authorize)
        view = await self._submit(session, "r1")
        # 撤权失败路径:failed + 原 code 语义,provider 第二轮零调用
        self.assertEqual(view, {"status": "failed", "code": "forbidden"})
        self.assertEqual(len(self.executed), 1)
        self.assertEqual(protocol.calls, 1)
        # 既有失败记账:仅第一轮注册过 attempt,被拒轮没有派发记账
        self.assertEqual(len(self._attempts(session)), 1)
        # 窗口时序:第二轮轮首授权放行,其 execute 回调撤销,窗口复核拒绝
        self.assertEqual(state["rounds"], 2)
        self.assertEqual(state["denied"], 1)
        echo_reads = self._echo_reads(accesses)
        self.assertEqual(len(echo_reads), 2)
        self.assertEqual(accesses[echo_reads[0]], ("read", "echo"))
        self.assertEqual(accesses[echo_reads[1] - 1], ("read", None))
        self.assertEqual(accesses[-1], ("read", "echo"))

    async def test_credential_callback_revocation_fails_before_dispatch(self):
        state, accesses, authorize, resolve_credential = self._gate(
            flip="credential")
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   text_result("never")])
        session = self._create(protocol, authorize=authorize,
                               resolve_credential=resolve_credential)
        view = await self._submit(session, "r1")
        self.assertEqual(view, {"status": "failed", "code": "forbidden"})
        self.assertEqual(len(self.executed), 1)
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(len(self._attempts(session)), 1)
        # 第二次凭证回调属于第二轮;窗口复核是第一个看到撤销的读取检查
        self.assertEqual(len(state["secrets"]), 2)
        self.assertEqual(state["denied"], 1)
        echo_reads = self._echo_reads(accesses)
        self.assertEqual(len(echo_reads), 2)
        self.assertEqual(accesses[-1], ("read", "echo"))

    async def test_unconfirmed_window_recheck_blocks_the_checkpoint(self):
        state, accesses, authorize, _ = self._gate(flip="execute", verdict=None)
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   text_result("never")])
        session = self._create(protocol, authorize=authorize)
        view = await self._submit(session, "r1")
        # 不可确认走 fail_or_block 的 blocked 映射,provider 零调用
        self.assertEqual(view, {"status": "blocked",
                                "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(len(self._attempts(session)), 1)
        self.assertEqual(state["denied"], 1)
        self.assertEqual(accesses[-1], ("read", "echo"))

    async def test_allowed_window_keeps_the_previous_behavior(self):
        # 普通两轮:窗口放行,既有派发/计量/attempt 不变
        state, accesses, authorize, _ = self._gate(flip="execute", arm_at=3)
        protocol = ScriptProtocol([tool_result(("echo", '{"word": "hi"}')),
                                   text_result("done")])
        session = self._create(protocol, authorize=authorize)
        view = await self._submit(session, "r1")
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(len(self.executed), 1)
        self.assertEqual(protocol.calls, 2)
        self.assertEqual(state["denied"], 0)
        # 轮首授权与窗口复核各问一次材料读取权,两次均放行
        self.assertEqual(len(self._echo_reads(accesses)), 2)

        # 压缩一轮:摘要采样、采用复查与窗口复核后,替换请求恰派发一次
        compact_protocol = ScriptedProtocol([REPLY, SUMMARY, "done"])
        compact_session = self._create(compact_protocol,
                                       authorize=lambda _access: True,
                                       provider=COMPACT_PROVIDER, tools=None)
        first = await self._submit(compact_session, "first")
        self.assertEqual(first["status"], "completed")
        second = await self._submit(compact_session, "second", content=QUESTION)
        self.assertEqual(second, {"status": "completed", "output": "done"})
        self.assertEqual(len(compact_protocol.requests), 3)
        [span] = [value for key, value in compact_session._journal.records.items()
                  if key.startswith("compaction:")]
        # 恰一次派发:采用复查通过,替换请求经窗口复核派发一次
        self.assertIn("replacement", span)
        self.assertIn("attempt:" + span["replacement"] + ":1",
                      compact_session._journal.records)
        self.assertEqual(compact_session.view()["status"], "completed")

    async def test_compaction_round_rejects_at_exactly_one_window(self):
        # 压缩轮撤销:采用前复查先拒绝;窗口复核不会对同一撤销第二次拒绝
        state, _accesses, authorize, _credential = self._gate(
            flip="execute", plain_read=True)
        protocol = ScriptedProtocol([REPLY, SUMMARY])
        session = self._create(protocol, authorize=authorize,
                               provider=COMPACT_PROVIDER, tools=None)
        first = await self._submit(session, "first")
        self.assertEqual(first["status"], "completed")
        second = await self._submit(session, "second", content=QUESTION)
        self.assertEqual(second, {"status": "failed", "code": "forbidden"})
        # 恰一次窗口语义(B4):撤销在摘要发送前窗口被拒,摘要与主请求
        # 均零派发;采用前复查不再对同一撤销第二次拒绝。
        self.assertEqual(state["denied"], 1)
        self.assertEqual(len(protocol.requests), 1)
        [span] = [value for key, value in session._journal.records.items()
                  if key.startswith("compaction:")]
        self.assertNotIn("replacement", span)

    async def test_summary_send_window_revocation_costs_zero_provider_calls(self):
        """B4:摘要 attempt 发送前对同一冻结 History 复核——execute 回调在
        摘要采样窗口撤销来源读取权后,摘要 provider 零调用,输入沿既有
        fail 回调落 failed(deny 撤权语义),被拒派发无 attempt 记账。"""
        state, _accesses, authorize, _credential = self._gate(
            flip="execute", plain_read=True)
        protocol = ScriptedProtocol([REPLY, SUMMARY])
        session = self._create(protocol, authorize=authorize,
                               provider=COMPACT_PROVIDER, tools=None)
        first = await self._submit(session, "first")
        self.assertEqual(first["status"], "completed")
        second = await self._submit(session, "second", content=QUESTION)
        self.assertEqual(second, {"status": "failed", "code": "forbidden"})
        # 摘要零派发:仅首轮 REPLY,摘要请求从未发送。
        self.assertEqual(len(protocol.requests), 1)
        # 摘要窗口拒绝发生在 attempt 存在之前:仅首轮注册过记账。
        self.assertEqual(len(self._attempts(session)), 1)
        # 压缩已开局(标记/选区/摘要请求先于采样提交),但无 replacement。
        [span] = [value for key, value in session._journal.records.items()
                  if key.startswith("compaction:")]
        self.assertNotIn("replacement", span)
        self.assertEqual(state["denied"], 1)

    async def test_summary_send_window_unconfirmed_blocks_the_checkpoint(self):
        """B4:窗口复核不可确认沿既有 fail 回调落 blocked,provider 零调用。"""
        state, _accesses, authorize, _credential = self._gate(
            flip="execute", verdict=None, plain_read=True)
        protocol = ScriptedProtocol([REPLY, SUMMARY])
        session = self._create(protocol, authorize=authorize,
                               provider=COMPACT_PROVIDER, tools=None)
        first = await self._submit(session, "first")
        self.assertEqual(first["status"], "completed")
        second = await self._submit(session, "second", content=QUESTION)
        self.assertEqual(second, {"status": "blocked",
                                  "code": "authorization-unavailable"})
        self.assertEqual(len(protocol.requests), 1)
        self.assertEqual(len(self._attempts(session)), 1)
        self.assertEqual(state["denied"], 1)
