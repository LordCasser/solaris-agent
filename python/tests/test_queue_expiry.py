"""Expired interactive queue heads are discarded before turn promotion."""

import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from solaris_agent.util import time as time_util

from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, make_interactive_server

_START = "2026-01-01T10:00:00+00:00"


class FakeClock:
    """Settable wall clock for persisted input deadlines."""

    def __init__(self):
        self.current = datetime.fromisoformat(_START)

    def now(self):
        return self.current

    def advance(self, milliseconds):
        self.current += timedelta(milliseconds=milliseconds)


class QueueExpiryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-queue-expiry-")
        self.data_dir = Path(self._temp.name)
        self._previous_clock = time_util.clock()
        self.clock = FakeClock()
        time_util.use_clock(self.clock)
        self.server = None

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await self.server.close()
        finally:
            time_util.use_clock(self._previous_clock)
            self._temp.cleanup()

    async def _preserved_crash_cut(self):
        """Cut the real preserve-stop journal before its subsequent pump."""
        held_protocol = PendingProtocol()
        self.server = make_interactive_server(
            self.data_dir, held_protocol, limits={"timeoutMs": 1000})
        session_id = str(uuid4())
        session = self.server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        first = await session.submit(request_id="r1", content="q1")
        await asyncio.wait_for(held_protocol.started.wait(), 1)
        queued = {"r2": "q2", "r3": "q3"}
        originals = {}
        await session.submit(request_id="r2", content="q2")
        originals["r2"] = dict(session._journal.records["input:r2"])
        self.clock.advance(500)
        await session.submit(request_id="r3", content="q3")
        originals["r3"] = dict(session._journal.records["input:r3"])

        self.assertEqual(await session.cancel(queue="preserve"),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(first.wait(), 1),
                         {"status": "cancelled"})
        path = self.data_dir / "chat" / (session_id + ".jsonl")
        await asyncio.wait_for(self.server.close(), 2)
        self.server = None

        lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
        stop_index = next(
            index for index, line in enumerate(lines)
            if any(change["id"] == "stop"
                   and change["value"].get("queue") == "preserve"
                   for change in json.loads(line)["changes"]))
        path.write_text("".join(lines[:stop_index + 1]), encoding="utf-8")
        return session_id, queued, originals

    def _restore(self, session_id, protocol):
        self.server = make_interactive_server(
            self.data_dir, protocol, limits={"timeoutMs": 1000})
        return self.server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)

    def _changes(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [change for line in path.read_text(encoding="utf-8").splitlines()
                for change in json.loads(line)["changes"]]

    @staticmethod
    def _input_values(changes, request_id):
        return [change["value"] for change in changes
                if change["id"] == "input:" + request_id]

    @staticmethod
    def _turns_for(changes, request_id):
        return [change["value"] for change in changes
                if change["id"].startswith("turn:")
                and change["value"]["requestId"] == request_id]

    async def test_recovery_discards_an_entire_expired_queue_without_turns(self):
        session_id, queued, _originals = await self._preserved_crash_cut()
        self.clock.advance(1500)
        protocol = FakeProtocol(text="must-not-run")
        restored = self._restore(session_id, protocol)
        submissions = {
            request_id: await restored.submit(request_id=request_id, content=content)
            for request_id, content in queued.items()
        }

        self.server.recover()

        for submission in submissions.values():
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                             {"status": "discarded", "code": "deadline"})
        changes = self._changes(restored)
        for request_id in queued:
            self.assertEqual(self._input_values(changes, request_id)[-1]["status"],
                             "discarded")
            self.assertEqual(self._input_values(changes, request_id)[-1]["code"],
                             "deadline")
            self.assertEqual(self._turns_for(changes, request_id), [])
        self.assertFalse([change for change in changes
                          if change["id"].startswith("message:")
                          and change["value"].get("content") in queued.values()])
        self.assertEqual(protocol.calls, 0)

    async def test_recovery_skips_expired_prefix_and_starts_valid_successor(self):
        session_id, queued, originals = await self._preserved_crash_cut()
        self.clock.advance(900)
        protocol = FakeProtocol(text="answer")
        restored = self._restore(session_id, protocol)
        expired = await restored.submit(request_id="r2", content=queued["r2"])
        valid = await restored.submit(request_id="r3", content=queued["r3"])

        self.server.recover()

        self.assertEqual(await asyncio.wait_for(expired.wait(), 1),
                         {"status": "discarded", "code": "deadline"})
        self.assertEqual(await asyncio.wait_for(valid.wait(), 1),
                         {"status": "completed", "output": "answer"})
        changes = self._changes(restored)
        expired_record = self._input_values(changes, "r2")[-1]
        self.assertEqual((expired_record["acceptedAt"], expired_record["deadlineAt"]),
                         (originals["r2"]["acceptedAt"],
                          originals["r2"]["deadlineAt"]))
        self.assertEqual(self._turns_for(changes, "r2"), [])
        started_record = self._input_values(changes, "r3")[-1]
        self.assertEqual((started_record["acceptedAt"], started_record["deadlineAt"]),
                         (originals["r3"]["acceptedAt"],
                          originals["r3"]["deadlineAt"]))
        self.assertEqual(self._turns_for(changes, "r3")[-1]["status"],
                         "completed")
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(protocol.requests[0]["payload"]["messages"][-1]["content"],
                         "q3")

    async def test_expired_blocked_turn_settles_without_starting_the_queue(self):
        decisions = {"execute": None}

        def authorize(access):
            return decisions.get(access["action"], True)

        protocol = FakeProtocol(text="must-not-run")
        self.server = make_interactive_server(
            self.data_dir, protocol, authorize=authorize,
            limits={"timeoutMs": 1000})
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        first = await session.submit(request_id="r1", content="q1")
        self.assertEqual(await asyncio.wait_for(first.wait(), 1),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        decisions["execute"] = True
        queued = [
            await session.submit(request_id="r2", content="q2"),
            await session.submit(request_id="r3", content="q3"),
        ]
        deadline = session._journal.records["input:r1"]["deadlineAt"]
        self.clock.advance(1500)

        self.server.recover()

        self.assertEqual(await asyncio.wait_for(first.wait(), 1),
                         {"status": "failed", "code": "deadline"})
        for submission in queued:
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                             {"status": "discarded", "code": "deadline"})
        changes = self._changes(session)
        self.assertEqual(session._journal.records["input:r1"]["deadlineAt"],
                         deadline)
        self.assertEqual(self._turns_for(changes, "r1")[-1]["status"], "failed")
        self.assertEqual(self._turns_for(changes, "r1")[-1]["code"], "deadline")
        for request_id in ("r2", "r3"):
            record = self._input_values(changes, request_id)[-1]
            self.assertEqual((record["status"], record["code"]),
                             ("discarded", "deadline"))
            self.assertEqual(self._turns_for(changes, request_id), [])
        self.assertEqual(protocol.calls, 0)


if __name__ == "__main__":
    unittest.main()
