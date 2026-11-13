"""Stop priority, deadline and blocked-authorization tests."""

import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from uuid import uuid4

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, make_server


def _execute(decision):
    """Authorize everything except execute, which follows `decision`."""

    def authorize(access):
        if access["action"] == "execute":
            return decision
        return True

    return authorize


class StopTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-stop-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _start(self, protocol, **assembly):
        """Assemble one server and create the standard generation session."""
        self.server = make_server(self.data_dir, protocol, **assembly)
        return self.server.create_session(channel="gen", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _changes(self, session):
        path = self.data_dir / "gen" / (session.session_id + ".jsonl")
        lines = path.read_text(encoding="utf-8").splitlines()
        return [change for line in lines for change in json.loads(line)["changes"]]

    @staticmethod
    def _values(changes, identifier):
        return [change["value"] for change in changes if change["id"] == identifier]

    async def test_cancel_in_flight_keeps_cancelled_against_late_result(self):
        protocol = PendingProtocol(swallow_cancel=True)
        session = self._start(protocol)
        submission = await session.submit(request_id="r1", content="hello")
        await asyncio.wait_for(protocol.started.wait(), 1)
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertEqual(session.view()["status"], "cancelled")
        changes = self._changes(session)
        self.assertEqual([value["status"] for value in self._values(changes, "stop")],
                         ["cancelled"])
        self.assertEqual([value["status"] for value in self._values(changes, "input:r1")],
                         ["accepted", "cancelled"])
        # 派发前已登记 attempt;吞取消后的迟到结果不采用,原身份结算 stop-unknown。
        attempts = [change for change in changes if change["id"].startswith("attempt:")]
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])
        pending, failed = attempts
        self.assertEqual(failed["id"], pending["id"])
        for field in ("number", "startedAt"):
            self.assertEqual(failed["value"][field], pending["value"][field])
        self.assertEqual(failed["value"]["error"], {"code": "stop-unknown"})
        self.assertIn("finishedAt", failed["value"])
        for attempt in attempts:
            for field in ("usage", "finalFields", "responseRef", "result"):
                self.assertNotIn(field, attempt["value"])
        requests = [change["value"] for change in changes
                    if change["id"].startswith("request:")]
        self.assertEqual(len(requests), 1)
        self.assertNotIn("result", requests[0])
        self.assertTrue(protocol.cancelled)
        self.assertEqual(protocol.calls, 1)

    async def test_cancel_after_completion_returns_completed(self):
        protocol = FakeProtocol(text="answer")
        session = self._start(protocol)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertEqual(await session.cancel(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertEqual(session.view()["status"], "completed")
        self.assertEqual(self._values(self._changes(session), "stop"), [])
        self.assertEqual(protocol.calls, 1)

    async def test_deadline_expiry_during_wait_fails_with_deadline(self):
        # 协议已进入 stream 之后才推进注入时钟。60s 期限，不靠 20ms 墙钟。
        from solaris_agent.util import time as time_util
        from .test_parallel_tools import DeadlineClock, bind_deadline_clock

        previous = time_util.clock()
        clock = DeadlineClock()
        time_util.use_clock(clock)
        try:
            protocol = PendingProtocol()
            with bind_deadline_clock(clock):
                session = self._start(protocol, limits={"timeoutMs": 60_000})
                submission = await session.submit(request_id="r1", content="hello")
                await asyncio.wait_for(protocol.started.wait(), 10)
                clock.advance(120_000)
                self.assertEqual(
                    await asyncio.wait_for(submission.wait(), 10),
                    {"status": "failed", "code": "deadline"})
                self.assertTrue(protocol.cancelled)
                self.assertEqual(session.view()["status"], "failed")
                changes = self._changes(session)
                attempts = [change for change in changes
                            if change["id"].startswith("attempt:")]
                self.assertEqual(
                    [change["value"]["status"] for change in attempts],
                    ["pending", "failed"])
                self.assertEqual(attempts[-1]["value"]["error"]["code"], "deadline")
                terminal = self._values(changes, "input:r1")[-1]
                self.assertEqual((terminal["status"], terminal["code"]),
                                 ("failed", "deadline"))
                self.assertIn("deadlineAt", terminal)
        finally:
            time_util.use_clock(previous)

    async def test_expired_deadline_before_dispatch_skips_the_model_call(self):
        protocol = FakeProtocol(text="answer")

        def slow_authorize(access):
            if access["action"] == "execute":
                time.sleep(0.02)
            return True

        session = self._start(protocol, limits={"timeoutMs": 10}, authorize=slow_authorize)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(), {"status": "failed", "code": "deadline"})
        self.assertEqual(protocol.calls, 0)
        changes = self._changes(session)
        self.assertFalse([change for change in changes if change["id"].startswith("attempt:")])
        self.assertEqual(self._values(changes, "input:r1")[-1]["code"], "deadline")

    async def test_unknown_execute_authorization_blocks_instead_of_failing(self):
        protocol = FakeProtocol(text="answer")
        session = self._start(protocol, authorize=_execute(None))
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(session.view()["status"], "blocked")
        self.assertEqual(protocol.calls, 0)
        terminal = self._values(self._changes(session), "input:r1")[-1]
        self.assertEqual((terminal["status"], terminal["code"]),
                         ("blocked", "authorization-unavailable"))

    async def test_denied_execute_authorization_fails_with_forbidden(self):
        protocol = FakeProtocol(text="answer")
        session = self._start(protocol, authorize=_execute(False))
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(), {"status": "failed", "code": "forbidden"})
        self.assertEqual(session.view()["status"], "failed")
        self.assertEqual(protocol.calls, 0)

    async def test_cancel_after_blocked_saves_stop_decision(self):
        protocol = FakeProtocol(text="answer")
        session = self._start(protocol, authorize=_execute(None))
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual((await submission.wait())["status"], "blocked")
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertEqual(session.view()["status"], "cancelled")

    async def test_close_settles_in_flight_attempt_and_keeps_checkpoint(self):
        protocol = PendingProtocol()
        session = self._start(protocol)
        await session.submit(request_id="r1", content="hello")
        await asyncio.wait_for(protocol.started.wait(), 1)
        await self.server.close()
        self.server = None
        self.assertTrue(protocol.cancelled)
        changes = self._changes(session)
        self.assertEqual(self._values(changes, "input:r1")[-1]["status"], "accepted")
        self.assertFalse([change for change in changes if change["id"] == "stop"])
        # 关闭保留可恢复检查点:已派发调用保留身份并记为 stop-unknown。
        attempts = [change for change in changes if change["id"].startswith("attempt:")]
        self.assertEqual([change["value"]["status"] for change in attempts],
                         ["pending", "failed"])
        self.assertEqual(attempts[-1]["value"]["error"],
                         {"code": "stop-unknown"})
        self.assertIn("finishedAt", attempts[-1]["value"])
        self.assertEqual(attempts[-1]["value"]["number"],
                         attempts[0]["value"]["number"])
        self.assertEqual(attempts[-1]["value"]["startedAt"],
                         attempts[0]["value"]["startedAt"])


if __name__ == "__main__":
    unittest.main()
