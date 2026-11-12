"""D5: an explicit recover resumes a blocked checkpoint instead of failing it."""

import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.session import usage as usage_read
from solaris_agent.util import time as time_util

from .fakes import (PRINCIPAL, PROVIDER, FakeProtocol, PendingProtocol,
                    make_interactive_server, make_server)

START = "2026-01-01T10:00:00+00:00"
HOUR = timedelta(hours=1)


class ExecuteGate:
    """Allow the first execute check, block the second, then follow `allow`.

    Generation blocks on the recheck after the frozen request and attempt 1
    are already durable. Later checks follow `allow` (`None` stays blocked).
    """

    def __init__(self):
        self.allow = None
        self.calls = 0

    def __call__(self, access):
        if access["action"] != "execute":
            return True
        self.calls += 1
        if self.calls == 1:
            return True
        if self.calls == 2:
            return None
        return self.allow


class Switch:
    """One mutable execute decision. `None` cannot be confirmed."""

    def __init__(self, execute=None):
        self.execute = execute

    def __call__(self, access):
        if access["action"] == "execute":
            return self.execute
        return True


class HoldingProtocol(PendingProtocol):
    """Pending stream that also keeps the frozen request it was given."""

    def __init__(self):
        super().__init__(text="answer")
        self.requests = []

    def stream(self, request):
        self.requests.append(request)
        return super().stream(request)


class FakeClock:
    """Settable instant plus timers the test fires by hand."""

    def __init__(self):
        self.current = datetime.fromisoformat(START)
        self.armed = []

    def now(self):
        return self.current

    def call_later(self, seconds, callback):
        timer = _Timer(self.current + timedelta(seconds=seconds), callback)
        self.armed.append(timer)
        return timer

    def at(self, instant):
        self.current = datetime.fromisoformat(instant)

    def fire_due(self):
        due = [timer for timer in self.armed
               if not timer.cancelled and timer.at <= self.current]
        self.armed = [timer for timer in self.armed if timer not in due]
        for timer in due:
            timer.callback()
        return len(due)


class _Timer:
    def __init__(self, at, callback):
        self.at = at
        self.callback = callback
        self.cancelled = False

    def cancel(self):
        self.cancelled = True


class BlockedResumeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-blocked-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self._previous_clock = time_util.clock()

    async def asyncTearDown(self):
        time_util.use_clock(self._previous_clock)
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _generation(self, protocol, authorize, limits=None):
        self.server = make_server(self.data_dir, protocol, authorize=authorize,
                                  limits=limits)
        return self.server.create_session(channel="gen", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def _block_generation(self, limits=None):
        """Block after the frozen request and its first attempt are durable."""
        protocol = FakeProtocol(text="answer")
        gate = ExecuteGate()
        session = self._generation(protocol, gate, limits=limits)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, 0)
        return session, submission, protocol, gate

    def _request_ref(self, session) -> str:
        refs = [key[len("request:"):] for key in session._journal.records
                if key.startswith("request:")]
        self.assertEqual(len(refs), 1)
        return refs[0]

    @staticmethod
    def _writes(session, identifier) -> int:
        count = 0
        text = session._journal.path.read_text(encoding="utf-8")
        for line in text.splitlines():
            for change in json.loads(line)["changes"]:
                if change["id"] == identifier:
                    count += 1
        return count

    async def test_generation_blocked_resumes_same_request_and_increments_attempt(self):
        session, submission, protocol, gate = await self._block_generation(
            limits={"timeoutMs": 60000})
        ref = self._request_ref(session)
        deadline = session._journal.records["input:r1"]["deadlineAt"]
        gate.allow = True
        self.assertTrue(session.recover())
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(self._request_ref(session), ref)
        self.assertFalse(any(key.startswith("conversation:")
                             for key in session._journal.records))
        failed = session._journal.records["attempt:" + ref + ":1"]
        succeeded = session._journal.records["attempt:" + ref + ":2"]
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(succeeded["status"], "succeeded")
        self.assertEqual(succeeded["number"], 2)
        self.assertEqual(session._journal.records["input:r1"]["deadlineAt"], deadline)

    async def test_interactive_blocked_resumes_the_original_turn_without_pumping(self):
        protocol = HoldingProtocol()
        gate = Switch(None)
        self.server = make_interactive_server(self.data_dir, protocol, authorize=gate)
        session = self.server.create_session(channel="chat", session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        first = await session.submit(request_id="r1", content="question-1")
        self.assertEqual(await first.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        second = await session.submit(request_id="r2", content="question-2")
        turn_id = session._journal.records["input:r1"]["turnId"]
        gate.execute = True
        self.assertTrue(session.recover())
        await asyncio.wait_for(protocol.started.wait(), 1)
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(session._journal.records["input:r1"]["turnId"], turn_id)
        self.assertEqual(session._turns[turn_id]["status"], "running")
        queued = session._journal.records["input:r2"]
        self.assertEqual(queued["status"], "queued")
        self.assertNotIn("turnId", queued)
        protocol.release.set()
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": "answer"})
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "answer"})
        self.assertEqual(protocol.calls, 2)

    async def test_workflow_blocked_resumes_the_original_checkpoint(self):
        saved = {}

        def advance(state, ctx):
            saved["seen"] = dict(state["saved"])
            if "1" not in state["saved"]:
                ctx.save({"phase": 1})
                raise ServiceError("authorization-unavailable")
            ctx.finish({"ok": True})

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {"n": 1},
            advance=advance,
            execute={"configurations": {"ask": {"model": "prov/text",
                                                "instructions": "x"}}})
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=FakeProtocol())
        session = self.server.create_session(channel="flow", session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(session._workflow["saved"], {"1": {"phase": 1}})
        revisions = self._writes(session, "workflow")
        self.assertTrue(session.recover())
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"ok": True}})
        self.assertEqual(saved["seen"], {"1": {"phase": 1}})
        self.assertEqual(session._workflow["saved"]["1"], {"phase": 1})
        self.assertEqual(self._writes(session, "workflow"), revisions)
        self.assertEqual(list(session._inputs), ["r1"])

    async def test_loop_blocked_resumes_the_active_round_or_stays_blocked(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        phase = {"n": 0}

        def advance(state, ctx):
            phase["n"] += 1
            if phase["n"] == 1:
                ctx.save({"phase": 1})
                raise ServiceError("authorization-unavailable")
            ctx.finish({"ok": True})

        channel = define_loop_channel(
            name="tick", version="1", interval_ms=3600000,
            initial=lambda content: {"question": content}, advance=advance,
            execute={"configurations": {"ask": {"model": "prov/text",
                                                "instructions": "x"}}})
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=FakeProtocol())
        session = self.server.create_session(channel="tick", session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="daily")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(session._loop["active"], "r1")
        self.assertEqual(session._loop["blocked"], "authorization-unavailable")
        self.assertTrue(session.recover())
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"ok": True}})
        self.assertNotIn("blocked", session._loop)
        self.assertIsNone(session._loop["active"])
        self.assertEqual(list(session._inputs), ["r1"])

        clock = FakeClock()
        time_util.use_clock(clock)
        parses = {"n": 0}

        def initial(content):
            parses["n"] += 1
            if parses["n"] > 1:
                raise ValueError("cannot parse")
            return {"question": content}

        def finish(_state, ctx):
            ctx.finish({"ok": True})

        held = define_loop_channel(
            name="tick", version="1", interval_ms=3600000, initial=initial,
            advance=finish,
            execute={"configurations": {"ask": {"model": "prov/text",
                                                "instructions": "x"}}})
        await self.server.close()
        self.server = create_agent_server(
            data_dir=self.data_dir / "schedule", channels=[held],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=FakeProtocol())
        schedule = self.server.create_session(channel="tick", session_id=str(uuid4()),
                                              principal=PRINCIPAL)
        first = await schedule.submit(request_id="r1", content="daily")
        self.assertEqual((await first.wait())["status"], "completed")
        clock.at(schedule.view()["loop"]["nextAt"])
        self.assertEqual(clock.fire_due(), 1)
        await asyncio.sleep(0)
        self.assertEqual(schedule.view()["loop"]["blocked"], "invalid-input")
        before = schedule._journal.path.read_bytes()
        self.assertFalse(schedule.recover())
        self.assertEqual(schedule._journal.path.read_bytes(), before)
        self.assertEqual(schedule.view()["loop"]["blocked"], "invalid-input")
        self.assertEqual(list(schedule._inputs), ["r1"])

    async def test_refused_recover_keeps_blocked_without_writes(self):
        session, submission, protocol, gate = await self._block_generation(
            limits={"timeoutMs": 60000})
        ref = self._request_ref(session)
        deadline = session._journal.records["input:r1"]["deadlineAt"]
        before_usage = usage_read.read(session, request_id="r1")
        before = session._journal.path.read_bytes()
        with self.assertRaises(ServiceError) as raised:
            session.recover()
        self.assertEqual(raised.exception.code, "authorization-unavailable")
        self.assertEqual(session._journal.path.read_bytes(), before)
        record = session._journal.records["input:r1"]
        self.assertEqual((record["status"], record["code"], record["deadlineAt"]),
                         ("blocked", "authorization-unavailable", deadline))
        self.assertEqual(usage_read.read(session, request_id="r1"), before_usage)
        self.assertEqual(session._journal.records["attempt:" + ref + ":1"]["status"],
                         "failed")
        self.assertNotIn("attempt:" + ref + ":2", session._journal.records)
        self.assertEqual(protocol.calls, 0)
        self.assertEqual((await submission.wait())["status"], "blocked")

    async def test_expired_blocked_checkpoint_settles_as_deadline(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        session, _submission, protocol, _gate = await self._block_generation(
            limits={"timeoutMs": 1000})
        deadline = session._journal.records["input:r1"]["deadlineAt"]
        clock.at("2026-01-01T10:00:02+00:00")
        with self.assertRaises(ServiceError) as raised:
            session.recover()
        self.assertEqual(raised.exception.code, "authorization-unavailable")
        record = session._journal.records["input:r1"]
        self.assertEqual((record["status"], record["code"], record["deadlineAt"]),
                         ("failed", "deadline", deadline))
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(session.view()["status"], "failed")

    async def test_cold_reopen_resumes_the_same_generation_request(self):
        session, _submission, first_protocol, gate = await self._block_generation()
        ref = self._request_ref(session)
        session_id = session.session_id
        await self.server.close()
        self.server = None
        gate.allow = True
        protocol = FakeProtocol(text="answer")
        self.server = make_server(self.data_dir, protocol, authorize=gate)
        restored = self.server.create_session(channel="gen", session_id=session_id,
                                              principal=PRINCIPAL)
        self.assertEqual(restored.view()["status"], "blocked")
        submission = await restored.submit(request_id="r1", content="hello")
        self.assertEqual((await submission.wait())["status"], "blocked")
        self.assertTrue(restored.recover())
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(first_protocol.calls, 0)
        self.assertEqual(self._request_ref(restored), ref)
        self.assertEqual(restored._journal.records["attempt:" + ref + ":2"]["status"],
                         "succeeded")
        self.assertFalse(any(key.startswith("conversation:")
                             for key in restored._journal.records))
