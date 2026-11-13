"""A direct request that already failed is replayed, never sampled twice.

A workflow phase addresses its direct samples by a stable key, and a loop
round is one of those inputs. The key's cache entry and the attempt that
produced it are committed in one batch, so a sample interrupted before that
batch leaves no cache entry — but the attempt's own terminal is already on
disk: `context._sample` settles it before it raises. Recovery re-drives
`advance` from the checkpoint, and that re-drive must find the failure the
earlier dispatch already judged instead of freezing and sending the same
request a second time. The terminal then carries the first failure's code
and its bounded `upstream` diagnostic.

The crash position is produced by failing the input's terminal write, which
is exactly the gap between the attempt record and the terminal, and the
dispatches are counted at the injected protocol, so a second send cannot be
mistaken for a projection. A saved stop decision keeps its own cancelled
terminal without that diagnostic, an input with no failed attempt keeps
sampling normally from its stable-key cache, and `advance` still resumes at
the checkpoint it saved before the interruption.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ModelError, create_agent_server,
                           define_loop_channel, define_workflow_channel)

from .fakes import PROVIDER, PRINCIPAL

UPSTREAM = {"upstream": {"type": "api_error"}}


def model_error(code, details=None):
    """One ModelError carrying the diagnostic this layer has to persist."""
    return ModelError(code, details=details)


class ReplayProtocol:
    """Fails the first dispatch, then answers differently if resampled.

    The second response is deliberately a different code with no diagnostic:
    a resend then replaces the first judgment on the terminal, which is the
    loss this suite has to rule out.
    """

    def __init__(self):
        self.calls = 0

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        if self.calls == 1:
            raise model_error("model-error", UPSTREAM)
        yield {"type": "result", "text": "second", "stop": "stop"}


class ScriptProtocol:
    """Protocol double yielding a scripted sequence and counting dispatches."""

    def __init__(self, *texts):
        self.calls = 0
        self._texts = list(texts)

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        yield {"type": "result", "text": self._texts.pop(0), "stop": "stop"}


def crash_on_terminal(session):
    """Die where the input terminal would be written, as a process would."""

    def crash(*_args, **_kwargs):
        asyncio.current_task().cancel()
        raise asyncio.CancelledError

    session._fail_input = crash


class DirectRequestReplayTests(unittest.IsolatedAsyncioTestCase):
    """Shared assembly for the workflow channel and its loop variant."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-replay-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    # ---- 装配 -----------------------------------------------------------

    @staticmethod
    def _configurations():
        return {"ask": {"model": "prov/text", "instructions": "Ask."}}

    def _workflow_channel(self, advance):
        return define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": self._configurations()},
            initial=lambda content: json.loads(content), advance=advance)

    def _loop_channel(self, advance):
        return define_loop_channel(
            name="tick", version="1", interval_ms=3600000,
            execute={"configurations": self._configurations()},
            initial=lambda content: {"question": content}, advance=advance)

    def _open(self, protocol, channel):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server

    def _create(self, protocol, channel, name):
        return self._open(protocol, channel).create_session(
            channel=name, session_id=str(uuid4()), principal=PRINCIPAL)

    def _reopen(self, protocol, channel, name, session_id):
        return self._open(protocol, channel).create_session(
            channel=name, session_id=session_id, principal=PRINCIPAL)

    # ---- 日志读取 -------------------------------------------------------

    def _changes(self, session, name):
        path = self.data_dir / name / (session.session_id + ".jsonl")
        return [change for line in path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    def _records(self, session, name):
        latest = {}
        for change in self._changes(session, name):
            latest[change["id"]] = change["value"]
        return latest

    def _ids(self, session, name, prefix):
        return {change["id"] for change in self._changes(session, name)
                if change["id"].startswith(prefix)}

    def _failed_attempt(self, session, name):
        [attempt] = [value for key, value in self._records(session, name).items()
                     if key.startswith("attempt:")
                     and value.get("status") == "failed"]
        return attempt

    async def _run_to_crash(self, session, request_id, content):
        """Drive one input until its terminal write is lost.

        The patch lives only for this drive: the failure write the driver
        reaches is replaced by the same cancellation a dying process would
        leave behind, so the attempt's own record is the last thing written.
        """
        settle = session._fail_input
        crash_on_terminal(session)
        try:
            submission = await session.submit(request_id=request_id,
                                              content=content)
            await submission._join()
        finally:
            session._fail_input = settle
        return submission

    async def _cold_restart(self, protocol, channel, name, session):
        """Close the crashed process and open a new one over its journal."""
        await self.server.close()
        self.server = None
        return self._reopen(protocol, channel, name, session.session_id)

    # ---- ① workflow ------------------------------------------------------

    async def test_a_workflow_direct_request_replays_its_failed_attempt(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.request("q1", "ask", "material"))

        channel = self._workflow_channel(advance)
        protocol = ReplayProtocol()
        session = self._create(protocol, channel, "flow")
        await self._run_to_crash(session, "r1", "{}")

        # 崩溃位置:attempt 已判定失败,检查点没有该 key 的缓存,输入未终态。
        self.assertEqual(protocol.calls, 1)
        attempt = self._failed_attempt(session, "flow")
        self.assertEqual(attempt["error"],
                         {"code": "model-error", "details": UPSTREAM})
        self.assertEqual(self._records(session, "flow")["input:r1"]["status"],
                         "accepted")
        self.assertNotIn("q1", session._journal.records["workflow"]["requests"])
        self.assertEqual(len(self._ids(session, "flow", "request:")), 1)

        restored = await self._cold_restart(protocol, channel, "flow", session)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="{}")
        # 重驱若再采样,调用计数与终态会一起改变;两者同一条断言一起显示。
        terminal = await resumed.wait()
        self.assertEqual(
            (protocol.calls, terminal),
            (1, {"status": "failed", "code": "model-error",
                 "details": UPSTREAM, "retryable": False}))
        # 零第二次派发:冻结请求和 attempt 都没有增加。
        self.assertEqual(len(self._ids(restored, "flow", "request:")), 1)
        self.assertEqual(len(self._ids(restored, "flow", "attempt:")), 1)
        record = self._records(restored, "flow")["input:r1"]
        self.assertEqual((record["status"], record["code"]),
                         ("failed", "model-error"))
        self.assertEqual(record["details"], attempt["error"]["details"])

    # ---- ② loop(同一轮内的直接请求)--------------------------------------

    async def test_a_loop_round_replays_its_failed_direct_request(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.request("q1", "ask", "material"))

        channel = self._loop_channel(advance)
        protocol = ReplayProtocol()
        session = self._create(protocol, channel, "tick")
        await self._run_to_crash(session, "r1", "daily")

        self.assertEqual(protocol.calls, 1)
        attempt = self._failed_attempt(session, "tick")
        self.assertEqual(attempt["error"],
                         {"code": "model-error", "details": UPSTREAM})

        restored = await self._cold_restart(protocol, channel, "tick", session)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="daily")
        terminal = await resumed.wait()
        self.assertEqual(
            (protocol.calls, terminal),
            (1, {"status": "failed", "code": "model-error",
                 "details": UPSTREAM, "retryable": False}))
        self.assertEqual(len(self._ids(restored, "tick", "request:")), 1)
        self.assertEqual(len(self._ids(restored, "tick", "attempt:")), 1)
        # 该轮失败后仍按既有结算离开活动位,只等下一个固定时点。
        self.assertIsNone(restored.view()["loop"]["active"])
        self.assertEqual(restored.view()["loop"]["status"], "waiting")

    # ---- ③ 已保存停止决定 ------------------------------------------------

    async def test_a_saved_stop_decision_wins_without_replaying_a_diagnostic(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.request("q1", "ask", "material"))

        channel = self._workflow_channel(advance)
        protocol = ReplayProtocol()
        session = self._create(protocol, channel, "flow")
        submission = await self._run_to_crash(session, "r1", "{}")

        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})

        restored = await self._cold_restart(protocol, channel, "flow", session)
        self.assertFalse(restored.recover())
        replayed = await restored.submit(request_id="r1", content="{}")
        self.assertEqual(await replayed.wait(), {"status": "cancelled"})
        # 失败 attempt 仍在盘上,但取消终态不重放它的诊断,也不重发。
        self.assertEqual(self._failed_attempt(restored, "flow")["error"],
                         {"code": "model-error", "details": UPSTREAM})
        terminal = self._records(restored, "flow")["input:r1"]
        self.assertNotIn("code", terminal)
        self.assertNotIn("details", terminal)
        self.assertEqual(protocol.calls, 1)

    # ---- ④ 没有失败 attempt 的 key ---------------------------------------

    async def test_a_key_without_a_failed_attempt_still_samples_and_continues(self):
        gate = asyncio.Event()
        started = asyncio.Event()

        async def advance(state, ctx):
            first = await ctx.request("q1", "ask", "material")
            if "1" not in state["saved"]:
                ctx.save({"first": first})
                started.set()
                await gate.wait()
                return
            second = await ctx.request("q2", "ask", "other")
            ctx.finish({"first": state["saved"]["1"]["first"],
                        "second": second})

        channel = self._workflow_channel(advance)
        protocol = ScriptProtocol("first", "second")
        session = self._create(protocol, channel, "flow")
        await session.submit(request_id="r1", content="{}")
        await asyncio.wait_for(started.wait(), 1)
        self.assertEqual(protocol.calls, 1)
        await self.server.close()
        self.server = None

        restored = self._reopen(protocol, channel, "flow", session.session_id)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="{}")
        self.assertEqual(await resumed.wait(),
                         {"status": "completed",
                          "output": {"first": "first", "second": "second"}})
        # q1 走稳定 key 缓存,advance 从已保存阶段续行,只新采样 q2。
        self.assertEqual(protocol.calls, 2)
        cached = restored._journal.records["workflow"]["requests"]
        self.assertEqual(sorted(cached), ["q1", "q2"])
        self.assertEqual(cached["q1"]["text"], "first")
        self.assertEqual(cached["q2"]["text"], "second")


if __name__ == "__main__":
    unittest.main()
