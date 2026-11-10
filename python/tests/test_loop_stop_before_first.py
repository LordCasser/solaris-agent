"""Loop session stop before the first round is admitted (D6)."""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_loop_channel
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER
from .test_loop import HOUR_MS, START, FakeClock, ScriptProtocol


def drive(coroutine):
    """Run one coroutine that finishes without awaiting."""
    try:
        coroutine.send(None)
    except StopIteration as done:
        return done.value
    finally:
        coroutine.close()


class LoopStopBeforeFirstTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-loop-stop-")
        self.clock = FakeClock()
        self.previous = time_util.clock()
        time_util.use_clock(self.clock)
        self.server = None
        self.initial_calls = 0

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        time_util.use_clock(self.previous)
        self.temp.cleanup()

    def channel(self, advance=None, initial=None):
        def default_initial(content):
            self.initial_calls += 1
            return {"question": content}

        def finish(_state, ctx):
            ctx.finish({"done": True})

        return define_loop_channel(
            name="tick", version="1", interval_ms=HOUR_MS,
            execute={"configurations": {
                "ask": {"model": "prov/text", "instructions": "Ask."}}},
            initial=initial or default_initial,
            advance=advance or finish)

    def create(self, channel=None):
        self.server = create_agent_server(
            data_dir=Path(self.temp.name), channels=[channel or self.channel()],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _ref: "secret",
            protocol=ScriptProtocol([]))
        return self.server.create_session(
            channel="tick", session_id=str(uuid4()), principal=PRINCIPAL)

    def _path(self, session):
        return Path(self.temp.name) / "tick" / (session.session_id + ".jsonl")

    def changes(self, session):
        text = self._path(session).read_text(encoding="utf-8")
        return [change for line in text.splitlines() if line
                for change in json.loads(line)["changes"]]

    def loop_records(self, session):
        return [change["value"] for change in self.changes(session)
                if change["id"] == "loop"]

    def reopen_session(self, session_id):
        if self.server is not None:
            return None
        self.server = create_agent_server(
            data_dir=Path(self.temp.name), channels=[self.channel()],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _ref: "secret",
            protocol=ScriptProtocol([]))
        return self.server.create_session(
            channel="tick", session_id=session_id, principal=PRINCIPAL)

    async def test_session_stop_before_first_admission_persists(self):
        session = self.create()
        receipt = await session.cancel(scope="session")
        self.assertEqual(receipt, {
            "sessionId": session.session_id,
            "status": "stopped",
            "cancelRequested": True,
        })
        loops = self.loop_records(session)
        self.assertEqual(len(loops), 1)
        self.assertEqual(loops[0]["rounds"], 0)
        self.assertTrue(loops[0]["stoppedAt"])
        self.assertNotIn("anchorAt", loops[0])
        self.assertNotIn("first", loops[0])
        self.assertFalse(any(change["id"].startswith("input:")
                             for change in self.changes(session)))
        self.assertFalse(any(change["id"] == "workflow"
                             for change in self.changes(session)))
        self.assertEqual(session.view()["loop"], {
            "status": "stopped", "active": None, "rounds": 0,
            "stoppedAt": loops[0]["stoppedAt"],
        })
        self.assertIsNone(session._loop_timer)
        self.assertEqual(self.clock.alive(), [])
        self.assertEqual(session._inputs, {})
        before = self._path(session).read_bytes()
        self.assertEqual(await session.cancel(scope="session"), receipt)
        self.assertEqual(self._path(session).read_bytes(), before)

    async def test_submit_after_stop_is_loop_stopped_and_admits_nothing(self):
        session = self.create()
        await session.cancel(scope="session")
        before = self._path(session).read_bytes()
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="r1", content="daily")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("loop-stopped", 409))
        self.assertEqual(self.initial_calls, 0)
        self.assertEqual(session._inputs, {})
        self.assertEqual(session._submissions, {})
        self.assertEqual(session._loop["rounds"], 0)
        self.assertIsNone(session._loop_timer)
        self.assertEqual(self.clock.alive(), [])
        self.assertEqual(self._path(session).read_bytes(), before)

    async def test_recover_after_stop_does_not_revive(self):
        session = self.create()
        await session.cancel(scope="session")
        session_id = session.session_id
        stopped_at = session._loop["stoppedAt"]
        await self.server.close()
        self.server = None
        restored = self.reopen_session(session_id)
        before = self._path(restored).read_bytes()
        self.assertFalse(restored.recover())
        self.assertEqual(restored._inputs, {})
        self.assertEqual(restored._loop, {"stoppedAt": stopped_at, "rounds": 0})
        self.assertIsNone(restored._loop_timer)
        self.assertEqual(self.clock.alive(), [])
        self.assertEqual(self._path(restored).read_bytes(), before)
        self.clock.at("2026-01-01T12:00:00+00:00")
        self.assertFalse(restored.recover())
        self.assertEqual(self.clock.fire_due(), 0)
        self.assertEqual(self.clock.alive(), [])
        self.assertEqual(restored._inputs, {})
        with self.assertRaises(ServiceError) as raised:
            await restored.submit(request_id="r1", content="daily")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("loop-stopped", 409))
        self.assertEqual(self._path(restored).read_bytes(), before)

    async def test_current_turn_without_a_round_writes_nothing(self):
        session = self.create()
        before = self._path(session).read_bytes()
        with self.assertRaises(ServiceError) as raised:
            await session.cancel(scope="current-turn")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("nothing-to-cancel", 409))
        self.assertEqual(self._path(session).read_bytes(), before)
        self.assertIsNone(session._loop)
        self.assertEqual(session._inputs, {})
        self.assertIsNone(session._loop_timer)
        self.assertEqual(self.clock.alive(), [])

    async def test_stop_during_first_initial_does_not_create_a_round(self):
        holder = {}

        def initial(content):
            self.initial_calls += 1
            drive(holder["session"].cancel(scope="session"))
            return {"question": content}

        session = self.create(self.channel(initial=initial))
        holder["session"] = session
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="r1", content="daily")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("loop-stopped", 409))
        self.assertEqual(self.initial_calls, 1)
        self.assertEqual(session._inputs, {})
        self.assertEqual(session._submissions, {})
        self.assertEqual(session._loop["rounds"], 0)
        self.assertNotIn("anchorAt", session._loop)
        self.assertIsNone(session._loop_timer)
        self.assertEqual(self.clock.alive(), [])
        self.assertFalse(any(change["id"].startswith("input:")
                             for change in self.changes(session)))

    async def test_cancel_after_a_round_keeps_the_round_receipt(self):
        session = self.create()
        submission = await session.submit(request_id="r1", content="daily")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"done": True}})
        self.assertEqual(await session.cancel(scope="session"),
                         {"status": "completed", "output": {"done": True}})
        view = session.view()["loop"]
        self.assertEqual(view["rounds"], 1)
        self.assertEqual(view["anchorAt"], START)
        self.assertEqual(view["status"], "stopped")
        self.assertTrue(view["stoppedAt"])
        self.assertEqual(self.clock.alive(), [])


if __name__ == "__main__":
    unittest.main()
