"""Loop channel end-to-end tests (F8): schedule, round isolation, stop, recovery."""

import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_loop_channel,
                           define_tool)
from solaris_agent.util import time as time_util
from solaris_agent.util.time import epoch_ms

from .fakes import PROVIDER, PRINCIPAL

START = "2026-01-01T10:00:00+00:00"
HOUR_MS = 3600000
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
FETCH_SCHEMA = {"type": "object", "properties": {"q": {"type": "string"}},
                "required": ["q"]}


def tool_result(*calls):
    """One tool-call result event; each call is a (name, raw-arguments) pair."""
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": f"call_{index}", "name": name, "arguments": arguments}
                          for index, (name, arguments) in enumerate(calls)]}


async def wait_then_finish(gate, ctx, output):
    """Release one blocked round once the test opens the gate."""
    await gate.wait()
    ctx.finish(output)


class FakeTimer:
    """One armed wake-up: the test fires it once the clock reached its point."""

    def __init__(self, at, callback):
        self.at = at
        self.callback = callback
        self.cancelled = False

    def cancel(self):
        self.cancelled = True


class FakeClock:
    """Injectable clock: a settable instant plus timers fired by the test."""

    def __init__(self, start=START):
        self.current = datetime.fromisoformat(start)
        self.armed = []

    def now(self):
        return self.current

    def call_later(self, seconds, callback):
        timer = FakeTimer(self.current + timedelta(seconds=seconds), callback)
        self.armed.append(timer)
        return timer

    def at(self, instant):
        self.current = datetime.fromisoformat(instant)

    def alive(self):
        """The points of the timers still armed; a cancelled one never fires."""
        return [timer.at.isoformat() for timer in self.armed if not timer.cancelled]

    def fire_due(self):
        """Fire every armed timer whose point arrived; returns how many fired."""
        live = [timer for timer in self.armed if not timer.cancelled]
        due = [timer for timer in live if timer.at <= self.current]
        self.armed = [timer for timer in self.armed if timer not in due]
        for timer in due:
            timer.callback()
        return len(due)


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


class LoopTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-loop-")
        self.data_dir = Path(self._temp.name)
        self.clock = FakeClock()
        self._previous_clock = time_util.clock()
        time_util.use_clock(self.clock)
        self.server = None
        self.entries = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        time_util.use_clock(self._previous_clock)
        self._temp.cleanup()

    # ---- 装配 -----------------------------------------------------------

    def _channel(self, advance, read_output=None, limits=None, initial=None):
        return define_loop_channel(
            name="tick", version="1", interval_ms=HOUR_MS,
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "tools": ["fetch"], "end": END_SCHEMA},
                "ask": {"model": "prov/text", "instructions": "Ask."},
            }},
            initial=initial or (lambda content: {"question": content}),
            advance=advance, read_output=read_output, limits=limits)

    def _fetch_tool(self, execute=None):
        def fetch(context):
            if execute is not None:
                return execute(context)
            return {"data": "D"}
        return define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch)

    def _open(self, protocol, channel, registered=None):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[self._fetch_tool()] if registered is None else registered)
        return self.server

    def _create(self, protocol, channel, registered=None):
        return self._open(protocol, channel, registered).create_session(
            channel="tick", session_id=str(uuid4()), principal=PRINCIPAL)

    def _reopen(self, protocol, channel, session_id):
        return self._open(protocol, channel).create_session(
            channel="tick", session_id=session_id, principal=PRINCIPAL)

    # ---- 日志读取 -------------------------------------------------------

    def _changes(self, session):
        path = self.data_dir / "tick" / (session.session_id + ".jsonl")
        return [change for line in path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    def _records(self, session, prefix):
        return [change["value"] for change in self._changes(session)
                if change["id"].startswith(prefix)]

    def _ids(self, session, prefix):
        return {change["id"] for change in self._changes(session)
                if change["id"].startswith(prefix)}

    async def _fire_due(self, session):
        """Fire the due timers and return the submissions they admitted."""
        known = set(session._submissions)
        fired = self.clock.fire_due()
        await asyncio.sleep(0)
        admitted = [value for key, value in session._submissions.items()
                    if key not in known]
        return fired, admitted

    # ---- a) 首轮立即执行 -------------------------------------------------

    async def test_first_external_submit_runs_the_first_round_at_once(self):
        def advance(state, ctx):
            self.entries.append(state["round"])
            ctx.finish({"round": state["round"],
                        "scheduledAt": state["schedule"]["scheduledAt"]})

        session = self._create(ScriptProtocol([]), self._channel(advance))
        submission = await session.submit(request_id="r1", content="daily")
        self.assertEqual(await submission.wait(),
                         {"status": "completed",
                          "output": {"round": 1, "scheduledAt": START}})
        # 首轮不经定时器:锚点与首轮 scheduledAt 都是首次接纳时刻
        self.assertEqual(self.entries, [1])
        view = session.view()
        self.assertEqual(view["kind"], "loop")
        self.assertEqual(view["loop"]["status"], "waiting")
        self.assertEqual(view["loop"]["rounds"], 1)
        self.assertEqual(view["loop"]["anchorAt"], START)
        self.assertEqual(view["loop"]["nextAt"], "2026-01-01T11:00:00+00:00")
        self.assertIsNone(view["loop"]["active"])
        first = self._records(session, "input:")[0]
        self.assertEqual((first["source"], first["round"], first["scheduledAt"]),
                         ("external", 1, START))
        self.assertEqual(self.clock.alive(), ["2026-01-01T11:00:00+00:00"])

    # ---- b) 两轮彼此独立 -------------------------------------------------

    async def test_rounds_start_from_empty_progress_and_new_conversations(self):
        async def advance(state, ctx):
            round_number = state["round"]
            self.entries.append({"round": round_number, "saved": dict(state["saved"]),
                                 "requests": dict(state["requests"]),
                                 "investigations": dict(state["investigations"])})
            candidate = await ctx.investigate("k", "probe", f"material {round_number}")
            ctx.finish(candidate)

        protocol = ScriptProtocol([
            tool_result(("end", '{"answer": "first round"}')),
            tool_result(("end", '{"answer": "second round"}')),
        ])
        session = self._create(protocol, self._channel(advance))
        first = await session.submit(request_id="r1", content="daily")
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": {"answer": "first round"}})
        self.clock.at("2026-01-01T11:00:00+00:00")
        fired, admitted = await self._fire_due(session)
        self.assertEqual((fired, len(admitted)), (1, 1))
        self.assertEqual(await admitted[0].wait(),
                         {"status": "completed", "output": {"answer": "second round"}})
        # 第二轮从空检查点开始:没有上一轮的 saved/requests/investigations
        self.assertEqual(self.entries[1],
                         {"round": 2, "saved": {}, "requests": {}, "investigations": {}})
        # 每轮自己的 conversation:同 key 不覆盖上一轮
        self.assertEqual(self._ids(session, "conversation:investigation:"),
                         {"conversation:investigation:r1:k",
                          "conversation:investigation:r2:k"})
        second = protocol.requests[1]["payload"]
        self.assertEqual([message["role"] for message in second["messages"]],
                         ["system", "user"])
        self.assertEqual(second["messages"][1]["content"], "material 2")
        self.assertNotIn("first round", json.dumps(second))
        view = session.view()
        self.assertEqual(view["loop"]["rounds"], 2)
        self.assertEqual(view["loop"]["nextAt"], "2026-01-01T12:00:00+00:00")

    # ---- c) 严格晚于收尾时间的下一个固定时点 -----------------------------

    async def test_next_point_is_the_first_one_after_the_round_ended(self):
        gate = asyncio.Event()
        started = asyncio.Event()

        def advance(state, ctx):
            ctx.save({"phase": 1})
            started.set()
            return wait_then_finish(gate, ctx, {"done": True})

        session = self._create(ScriptProtocol([]), self._channel(advance))
        submission = await session.submit(request_id="r1", content="daily")
        await asyncio.wait_for(started.wait(), 1)
        # 本轮在 11:20 收尾:11:00 不补跑,下一轮是 12:00 而不是 11:30
        self.clock.at("2026-01-01T11:20:00+00:00")
        gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"done": True}})
        self.assertEqual(session.view()["loop"]["nextAt"],
                         "2026-01-01T12:00:00+00:00")
        self.assertEqual(self.clock.alive(), ["2026-01-01T12:00:00+00:00"])
        self.clock.at("2026-01-01T11:30:00+00:00")
        fired, admitted = await self._fire_due(session)
        self.assertEqual((fired, admitted), (0, []))

    # ---- c2) 迟到的唤醒与时钟调整 ----------------------------------------

    async def test_a_late_wake_takes_only_the_most_recent_point(self):
        def advance(state, ctx):
            self.entries.append(state["schedule"]["scheduledAt"])
            ctx.finish({"round": state["round"]})

        session = self._create(ScriptProtocol([]), self._channel(advance))
        first = await session.submit(request_id="r1", content="daily")
        await first.wait()
        # 时钟向后:唤醒不得提前接纳,只重装原 nextAt
        self.clock.at("2026-01-01T09:00:00+00:00")
        fired, admitted = await self._fire_due(session)
        self.assertEqual((fired, admitted), (0, []))
        self.assertEqual(self.clock.alive(), ["2026-01-01T11:00:00+00:00"])
        # 时钟向前跨过 11:00 与 12:00:只取最近已到点,不补跑被跳过的点
        self.clock.at("2026-01-01T12:30:00+00:00")
        fired, admitted = await self._fire_due(session)
        self.assertEqual((fired, len(admitted)), (1, 1))
        self.assertEqual(await admitted[0].wait(),
                         {"status": "completed", "output": {"round": 2}})
        self.assertEqual(self.entries, [START, "2026-01-01T12:00:00+00:00"])
        self.assertEqual(admitted[0].request_id,
                         "loop-" + str(epoch_ms("2026-01-01T12:00:00+00:00")))
        view = session.view()
        self.assertEqual((view["loop"]["rounds"], view["loop"]["nextAt"]),
                         (2, "2026-01-01T13:00:00+00:00"))

    # ---- d) 取消:停未来触发并收尾当前轮 ---------------------------------

    async def test_cancel_stops_future_rounds_and_closes_the_running_one(self):
        gate = asyncio.Event()
        entered = asyncio.Event()

        async def advance(state, ctx):
            await ctx.investigate("k", "probe", "material")
            ctx.finish({"answer": "late"})

        async def fetch(_context):
            entered.set()
            await gate.wait()
            return {"data": "D"}

        tool = define_tool(name="fetch", description="Fetch material.",
                           parameters=FETCH_SCHEMA, execute=fetch)
        session = self._create(ScriptProtocol([tool_result(("fetch", '{"q": "x"}'))]),
                               self._channel(advance), registered=[tool])
        submission = await session.submit(request_id="r1", content="daily")
        await asyncio.wait_for(entered.wait(), 1)
        self.assertEqual(session.view()["loop"]["status"], "running")
        self.assertEqual(session.view()["loop"]["active"], "r1")
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        # 调查与在途调用随本轮同批收束
        final = self._records(session, "workflow")[-1]
        self.assertEqual(final["investigations"]["k"]["status"], "failed")
        self.assertEqual(final["investigations"]["k"]["code"], "cancelled")
        calls = [call for call in self._records(session, "call:")
                 if call["name"] == "fetch"]
        self.assertEqual((calls[-1]["status"], calls[-1]["error"]["code"]),
                         ("failed", "cancelled"))
        # 调度停未来触发:不再有定时器,跨过下一时间点也不产生新一轮
        view = session.view()
        self.assertEqual(view["loop"]["status"], "stopped")
        self.assertIsNone(view["loop"]["active"])
        self.assertTrue(view["loop"]["stoppedAt"])
        self.assertEqual(self.clock.alive(), [])
        self.clock.at("2026-01-01T12:00:00+00:00")
        fired, admitted = await self._fire_due(session)
        self.assertEqual((fired, admitted), (0, []))
        self.assertEqual(len(session._inputs), 1)

    async def test_cancel_while_waiting_only_saves_the_stop(self):
        def advance(_state, ctx):
            ctx.finish({"done": True})

        session = self._create(ScriptProtocol([]), self._channel(advance))
        submission = await session.submit(request_id="r1", content="daily")
        await submission.wait()
        self.assertEqual(await session.cancel(),
                         {"status": "completed", "output": {"done": True}})
        view = session.view()
        self.assertEqual(view["loop"]["status"], "stopped")
        self.assertEqual(view["loop"]["rounds"], 1)
        self.assertEqual(self.clock.alive(), [])

    # ---- e) 重启按调度状态与当前时间重算 --------------------------------

    async def test_restart_recomputes_the_next_point_from_the_schedule(self):
        def advance(state, ctx):
            self.entries.append(state["round"])
            ctx.finish({"round": state["round"]})

        channel = self._channel(advance)
        session = self._create(ScriptProtocol([]), channel)
        first = await session.submit(request_id="r1", content="daily")
        await first.wait()
        self.clock.at("2026-01-01T10:10:00+00:00")
        session_id = session.session_id
        await self.server.close()
        self.server = None
        # 恢复时点仍早于下一时间点:保留 11:00 并重新装上定时器
        early = self._reopen(ScriptProtocol([]), channel, session_id)
        early.recover()
        self.assertEqual(early.view()["loop"]["nextAt"],
                         "2026-01-01T11:00:00+00:00")
        self.assertEqual(self.clock.alive(), ["2026-01-01T11:00:00+00:00"])
        # 离线跨过 11:00 与 12:00:不补跑任何已到点,只留 13:00
        await self.server.close()
        self.server = None
        self.clock.at("2026-01-01T12:10:00+00:00")
        late = self._reopen(ScriptProtocol([]), channel, session_id)
        self.assertTrue(late.recover())
        self.assertEqual(len(late._inputs), 1)
        self.assertEqual(late.view()["loop"]["nextAt"],
                         "2026-01-01T13:00:00+00:00")
        self.assertEqual(self.clock.alive(), ["2026-01-01T13:00:00+00:00"])
        # 重复 resume 不改变正常等待
        late.recover()
        self.assertEqual(late.view()["loop"]["nextAt"],
                         "2026-01-01T13:00:00+00:00")
        self.assertEqual(self.clock.alive(), ["2026-01-01T13:00:00+00:00"])
        self.assertEqual(self.entries, [1])

    async def test_restart_resumes_the_interrupted_round(self):
        gate = asyncio.Event()
        started = asyncio.Event()

        def advance(state, ctx):
            self.entries.append(state["round"])
            if state["saved"] or state["round"] != 1:
                ctx.finish({"round": state["round"]})
                return None
            ctx.save({"phase": 1})
            started.set()
            return wait_then_finish(gate, ctx, {"round": 1})

        channel = self._channel(advance)
        session = self._create(ScriptProtocol([]), channel)
        submission = await session.submit(request_id="r1", content="daily")
        await asyncio.wait_for(started.wait(), 1)
        session_id = session.session_id
        await self.server.close()
        self.server = None
        restored = self._reopen(ScriptProtocol([]), channel, session_id)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="daily")
        self.assertEqual(await resumed.wait(),
                         {"status": "completed", "output": {"round": 1}})
        # 恢复的是原轮:不重新接纳同一时间点,也不重跑 initial
        self.assertEqual(self.entries, [1, 1])
        self.assertEqual(len(restored._inputs), 1)
        self.assertEqual(restored.view()["loop"]["rounds"], 1)
        self.assertEqual(restored.view()["loop"]["nextAt"],
                         "2026-01-01T11:00:00+00:00")

    # ---- f) 单轮失败不阻断下一轮 ----------------------------------------

    async def test_a_failed_round_waits_for_the_next_point(self):
        def advance(state, ctx):
            self.entries.append(state["round"])
            if state["round"] == 1:
                raise ValueError("host bug")
            ctx.finish({"round": state["round"]})

        session = self._create(ScriptProtocol([]), self._channel(advance))
        first = await session.submit(request_id="r1", content="daily")
        self.assertEqual(await first.wait(),
                         {"status": "failed", "code": "internal-error"})
        self.assertEqual(session.view()["loop"]["status"], "waiting")
        self.assertEqual(session.view()["loop"]["nextAt"],
                         "2026-01-01T11:00:00+00:00")
        self.clock.at("2026-01-01T11:00:00+00:00")
        fired, admitted = await self._fire_due(session)
        self.assertEqual((fired, len(admitted)), (1, 1))
        self.assertEqual(await admitted[0].wait(),
                         {"status": "completed", "output": {"round": 2}})
        self.assertEqual(self.entries, [1, 2])
        view = session.view()
        self.assertEqual((view["loop"]["status"], view["loop"]["rounds"]),
                         ("waiting", 2))
        self.assertEqual(view["status"], "completed")

    async def test_a_round_that_outlives_its_deadline_waits_for_the_next_point(self):
        gate = asyncio.Event()
        started = asyncio.Event()

        def advance(_state, ctx):
            started.set()
            return wait_then_finish(gate, ctx, {"done": True})

        channel = self._channel(advance, limits={"timeoutMs": 120000})
        session = self._create(ScriptProtocol([]), channel)
        submission = await session.submit(request_id="r1", content="daily")
        await asyncio.wait_for(started.wait(), 1)
        self.clock.at("2026-01-01T10:05:00+00:00")
        gate.set()
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "deadline"})
        # 到期收尾后不立即重试整个流程,只等下一个固定时间点
        view = session.view()
        self.assertEqual(view["loop"]["status"], "waiting")
        self.assertEqual(view["loop"]["nextAt"], "2026-01-01T11:00:00+00:00")

    # ---- 接纳边界与失败 -------------------------------------------------

    async def test_a_session_created_but_never_submitted_reopens(self):
        def advance(_state, ctx):
            ctx.finish({"done": True})

        channel = self._channel(advance)
        session = self._create(ScriptProtocol([]), channel)
        session_id = session.session_id
        # 创建只保存锁定配置:没有调度记录,也没有检查点
        self.assertEqual(self._records(session, "loop"), [])
        await self.server.close()
        self.server = None
        restored = self._reopen(ScriptProtocol([]), channel, session_id)
        self.assertEqual(restored.view()["status"], "open")
        self.assertIsNone(restored.view().get("loop"))
        submission = await restored.submit(request_id="r1", content="daily")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"done": True}})
        self.assertEqual(restored.view()["loop"]["anchorAt"], START)

    async def test_reserved_prefix_and_second_external_inputs_are_rejected(self):
        def advance(_state, ctx):
            ctx.finish({"done": True})

        session = self._create(ScriptProtocol([]), self._channel(advance))
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="loop-1767261600000", content="daily")
        self.assertEqual(raised.exception.code, "invalid-request-id")
        self.assertEqual(self._records(session, "loop"), [])
        submission = await session.submit(request_id="r1", content="daily")
        await submission.wait()
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="r2", content="other")
        self.assertEqual(raised.exception.code, "input-limit")
        again = await session.submit(request_id="r1", content="changed")
        self.assertEqual(await again.wait(),
                         {"status": "completed", "output": {"done": True}})
        self.assertEqual(self._ids(session, "input:"), {"input:r1"})

    async def test_schedule_is_blocked_when_a_round_cannot_be_initialized(self):
        def advance(_state, ctx):
            ctx.finish({"done": True})

        parses = []

        def initial(content):
            parses.append(content)
            if len(parses) > 1:
                raise ValueError("cannot parse")
            return {"question": content}

        session = self._create(ScriptProtocol([]),
                               self._channel(advance, initial=initial))
        first = await session.submit(request_id="r1", content="daily")
        await first.wait()
        # 第二轮 initial 失败:不产生半初始化轮次,只保存调度阻塞原因
        self.clock.at("2026-01-01T11:00:00+00:00")
        fired, admitted = await self._fire_due(session)
        self.assertEqual((fired, admitted), (1, []))
        view = session.view()
        self.assertEqual(view["loop"]["status"], "blocked")
        self.assertEqual(view["loop"]["blocked"], "invalid-input")
        self.assertEqual(len(session._inputs), 1)
        self.assertEqual(self.clock.alive(), [])

    def test_loop_channel_declaration_validation(self):
        def advance(_state, _ctx):
            return None

        configs = {"configurations": {"ask": {"model": "prov/text",
                                              "instructions": "x"}}}
        for interval in (0, -1, True, "60000", None):
            with self.assertRaises(ServiceError) as raised:
                define_loop_channel(name="tick", version="1", interval_ms=interval,
                                    execute=configs,
                                    initial=lambda content: content, advance=advance)
            self.assertEqual(raised.exception.code, "invalid-channel")
        with self.assertRaises(ServiceError) as raised:
            self._channel(advance, limits={"maxQueuedInputs": 1})
        self.assertEqual(raised.exception.code, "invalid-limits")
        with self.assertRaises(ServiceError) as raised:
            self._channel(advance, read_output="not callable")
        self.assertEqual(raised.exception.code, "invalid-read-output")
        with self.assertRaises(ServiceError) as raised:
            define_loop_channel(name="tick", version="1", interval_ms=HOUR_MS,
                                execute={"configurations": {}},
                                initial=lambda content: content, advance=advance)
        self.assertEqual(raised.exception.code, "invalid-channel")
        channel = self._channel(advance)
        self.assertEqual(channel.kind, "loop")
        self.assertEqual(channel.interval_ms, HOUR_MS)
        self.assertEqual(sorted(channel.execute["configurations"]), ["ask", "probe"])


if __name__ == "__main__":
    unittest.main()
