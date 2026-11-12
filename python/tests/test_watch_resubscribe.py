"""Observation buffer exhaustion keeps a resubscribable commit watermark."""

import unittest
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.session.watch import _Delta

from . import test_session_usage as helpers
from .fakes import FakeProtocol


class WatchResubscribeTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    generation = helpers.SessionUsageTests.generation

    def _delta(self, session, text):
        return _Delta(session._journal.seq, session.session_id, None, None,
                      False, {"text": text})

    async def _slow_observer(self, observer):
        with self.assertRaises(ServiceError) as caught:
            await anext(observer)
        error = caught.exception
        self.assertEqual((error.code, error.status), ("slow-observer", 503))
        self.assertEqual(set(error.details), {"constraint", "lastCommitSeq"})
        self.assertEqual(error.details["constraint"], "observation")
        self.assertIs(type(error.details["lastCommitSeq"]), int)
        self.assertGreater(error.details["lastCommitSeq"], 0)
        with self.assertRaises(StopAsyncIteration):
            await anext(observer)
        return error

    async def test_thirty_three_notices_report_the_delivered_boundary(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        self.assertIsNone(observer._last_delivered_seq)
        first = await anext(observer)
        self.assertEqual(first["type"], "snapshot")
        self.assertEqual(observer._retained, 0)
        self.assertEqual(observer._last_delivered_seq, first["commitSeq"])
        for index in range(32):
            session._append([{"id": f"flood-{index}", "value": index}])
            self.assertFalse(observer._ended)
            self.assertEqual(observer._last_delivered_seq, first["commitSeq"])
        session._append([{"id": "flood-32", "value": 32}])
        error = await self._slow_observer(observer)
        self.assertEqual(error.details["lastCommitSeq"], first["commitSeq"])
        self.assertLessEqual(error.details["lastCommitSeq"],
                             session.activity()["commitSeq"])
        self.assertFalse(session._watchers)

    async def test_watermark_is_monotonic_and_within_the_session_commit(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        delivered = []
        item = await anext(observer)
        delivered.append(item["commitSeq"])
        self.assertEqual(observer._last_delivered_seq, delivered[-1])
        for index in range(3):
            session._append([{"id": f"mono-{index}", "value": index}])
            item = await anext(observer)
            delivered.append(item["commitSeq"])
            self.assertGreater(delivered[-1], delivered[-2])
            self.assertEqual(observer._last_delivered_seq, delivered[-1])
        session._append([{"id": "queued-only", "value": 1}])
        self.assertEqual(observer._last_delivered_seq, delivered[-1])
        self.assertLess(observer._last_delivered_seq, session._journal.seq)
        for index in range(40):
            if observer._ended:
                break
            session._append([{"id": f"mono-rest-{index}", "value": index}])
        self.assertTrue(observer._ended)
        error = await self._slow_observer(observer)
        current = session.activity()["commitSeq"]
        self.assertEqual(error.details["lastCommitSeq"], delivered[-1])
        self.assertLessEqual(error.details["lastCommitSeq"], current)
        self.assertGreater(current, delivered[0])

    async def test_undelivered_watch_uses_the_opening_commit(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        opening = session._journal.seq
        self.assertIsNone(observer._last_delivered_seq)
        for index in range(31):
            session._append([{"id": f"open-{index}", "value": index}])
            self.assertFalse(observer._ended)
        session._append([{"id": "open-31", "value": 31}])
        error = await self._slow_observer(observer)
        self.assertEqual(error.details["lastCommitSeq"], opening)
        self.assertIsNone(observer._last_delivered_seq)

    async def test_preview_wakeups_share_the_thirty_two_notice_budget(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        first = await anext(observer)
        for index in range(32):
            observer._enqueue_delta(self._delta(session, f"d{index}"))
            self.assertFalse(observer._ended)
        self.assertEqual(observer._last_delivered_seq, first["commitSeq"])
        observer._enqueue_delta(self._delta(session, "over"))
        error = await self._slow_observer(observer)
        self.assertEqual(error.details["lastCommitSeq"], first["commitSeq"])
        self.assertLessEqual(error.details["lastCommitSeq"],
                             session._journal.seq)

    async def test_resubscribe_is_the_live_snapshot_without_replay(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        first = await anext(observer)
        for index in range(33):
            session._append([{"id": f"gap-{index}", "value": index}])
        error = await self._slow_observer(observer)
        last = error.details["lastCommitSeq"]
        self.assertEqual(last, first["commitSeq"])
        self.assertGreater(session._journal.seq, last)
        again = session.watch()
        snapshot = await anext(again)
        self.assertEqual(snapshot["type"], "snapshot")
        self.assertGreaterEqual(snapshot["commitSeq"], last)
        self.assertEqual(snapshot["commitSeq"], session.activity()["commitSeq"])
        self.assertEqual(list(again._queue), [])
        seq = session._append([{"id": "after-renew", "value": 1}])
        nxt = await anext(again)
        self.assertEqual(nxt["type"], "activity")
        self.assertEqual(nxt["commitSeq"], seq)
        self.assertGreater(nxt["commitSeq"], last)
        await again.aclose()

    async def test_aclose_does_not_raise_the_budget_error(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        await anext(observer)
        await observer.aclose()
        with self.assertRaises(StopAsyncIteration):
            await anext(observer)
        self.assertFalse(session._watchers)

    async def test_writer_and_activity_continue_after_slow_observer(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        await anext(observer)
        for index in range(33):
            session._append([{"id": f"busy-{index}", "value": index}])
        error = await self._slow_observer(observer)
        seq = session._append([{"id": "after-slow", "value": 1}])
        view = session.activity()
        self.assertEqual(view["commitSeq"], seq)
        self.assertGreaterEqual(view["commitSeq"],
                                error.details["lastCommitSeq"])
        result = await (await session.submit(
            request_id="r1", content="still works")).wait()
        self.assertEqual(result["status"], "completed")
        self.assertGreaterEqual(session.activity()["commitSeq"], seq)

    async def test_observation_failed_carries_the_same_watermark(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        opening = session._journal.seq
        with mock.patch("solaris_agent.session.watch.session_activity",
                        side_effect=RuntimeError("project")):
            with self.assertRaises(ServiceError) as caught:
                await anext(observer)
        error = caught.exception
        self.assertEqual((error.code, error.status),
                         ("observation-failed", 503))
        self.assertEqual(error.details, {
            "constraint": "observation", "lastCommitSeq": opening})
        self.assertIsNone(observer._last_delivered_seq)
        with self.assertRaises(StopAsyncIteration):
            await anext(observer)

        healthy = session.watch()
        first = await anext(healthy)
        with mock.patch("solaris_agent.session.watch.activity._runtime",
                        side_effect=RuntimeError("notify")):
            seq = session._append([{"id": "notify-fail", "value": 1}])
        self.assertEqual(session._journal.seq, seq)
        with self.assertRaises(ServiceError) as caught:
            await anext(healthy)
        self.assertEqual(caught.exception.details, {
            "constraint": "observation",
            "lastCommitSeq": first["commitSeq"]})
        self.assertEqual(healthy._last_delivered_seq, first["commitSeq"])
        self.assertEqual(session.activity()["commitSeq"], seq)
