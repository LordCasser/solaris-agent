"""Real Session/Journal activity observation and bounded consumer lifetime."""

import asyncio
import copy
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.core.tool import evidence
from solaris_agent.storage import journal as journal_module
from solaris_agent.storage import response as response_storage
from solaris_agent.util import time as time_util

from . import test_session_activity as activity_helpers
from . import test_session_usage as helpers
from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL
from .test_delegation import Lane, tool_result
from .test_loop import FakeClock
from .test_watch_preview import StreamProtocol, delta, script


class SessionWatchActivityTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    generation = helpers.SessionUsageTests.generation
    interactive = helpers.SessionUsageTests.interactive
    program = helpers.SessionUsageTests.program
    unchanged = helpers.SessionUsageTests.unchanged
    until = activity_helpers.SessionActivityTests.until
    cold_copy = activity_helpers.SessionActivityTests.cold_copy

    async def error(self, code, status, operation):
        with self.assertRaises(ServiceError) as caught:
            await operation
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    async def exhausted(self, observer):
        with self.assertRaises(StopAsyncIteration):
            await anext(observer)

    async def through(self, observer, seq):
        items = []
        while not items or items[-1]["commitSeq"] < seq:
            items.append(await asyncio.wait_for(anext(observer), 2))
        self.assertEqual(items[-1]["commitSeq"], seq)
        return items

    async def test_initial_registration_and_real_waiting_runtime_are_fixed(self):
        session = self.create(self.interactive(), PendingProtocol())
        calls = []
        session.authorize = lambda access: calls.append(copy.deepcopy(access)) or True
        initial = session.activity()
        calls.clear()
        observer = session.watch()
        self.assertIs(aiter(observer), observer)
        self.assertEqual(calls, [])
        submission = await session.submit(request_id="owner", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        self.assertEqual(await anext(observer),
                         {**initial, "type": "snapshot", "partials": []})
        notices = await self.through(observer, session._journal.seq)
        self.assertTrue(all(item["type"] == "activity" for item in notices))
        self.assertEqual([item["commitSeq"] for item in notices],
                         list(range(initial["commitSeq"] + 1, session._journal.seq + 1)))
        self.assertTrue(all(item["partials"] == [] for item in notices))
        await observer.aclose()
        waiting = session.watch()
        snapshot = await anext(waiting)
        self.assertEqual(snapshot["requests"][0]["status"], "running")
        self.assertEqual(snapshot["conversations"][0]["activity"], "model")
        reference = snapshot["requests"][0]["requestRef"]
        session.protocol.release.set()
        self.assertEqual((await submission.wait())["status"], "completed")
        terminal = await self.through(waiting, session._journal.seq)
        self.assertEqual(terminal[-1]["requests"][0]["status"], "completed")
        self.assertTrue(all(item["requests"][0]["requestRef"] == reference
                            for item in terminal))
        self.assertEqual(terminal[-1]["conversations"][0]["status"], "completed")
        self.assertTrue(all(call["sources"] == [] and "model" not in call
                            and "tool" not in call for call in calls
                            if call["action"] == "read" and "sources" in call))
        await waiting.aclose()
        await self.exhausted(waiting)
        self.assertFalse(session._watchers)

    async def test_first_read_reentry_keeps_initial_then_every_original_seq(self):
        session = self.create(self.interactive(), PendingProtocol())
        observer = session.watch()
        initial_seq = session._journal.seq
        submitted = []
        reads = 0

        def authorize(access):
            nonlocal reads
            if access.get("sources") == []:
                reads += 1
                if reads == 1:
                    for request_id in ("a", "b", "c"):
                        submitted.append(helpers.synchronous(session.submit(
                            request_id=request_id, content=request_id)))
            return True

        session.authorize = authorize
        first = await anext(observer)
        self.assertEqual((first["type"], first["commitSeq"]), ("snapshot", initial_seq))
        self.assertIsNone(first["conversations"][0]["turnId"])
        items = [await anext(observer) for _ in range(3)]
        self.assertEqual([item["commitSeq"] for item in items],
                         [initial_seq + 1, initial_seq + 2, initial_seq + 3])
        turn_id = session._inputs["a"]["turnId"]
        self.assertTrue(all(item["conversations"][0]["turnId"] == turn_id for item in items))
        self.assertEqual(reads, 8)
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        # Capture ordinary runtime for a real still-pending canonical attempt.
        await self.through(observer, session._journal.seq)
        session._append([{"id": "watch-marker", "value": 1}])
        old_seq = session._journal.seq
        observations = session._attempt_observations
        session._attempt_observations = {}
        old = await anext(observer)
        self.assertEqual(old["commitSeq"], old_seq)
        self.assertEqual(old["requests"][0]["status"], "running")
        session._attempt_observations = observations
        await observer.aclose()
        session.protocol.release.set()
        for submission in submitted:
            await submission.wait()

    async def test_budget_includes_initial_and_inflight_without_blocking_commits(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        initial = session._journal.seq
        for i in range(31):
            session._append([{"id": "watch-marker", "value": i}])
        self.assertEqual((await anext(observer))["commitSeq"], initial)
        for i in range(31):
            self.assertEqual((await anext(observer))["commitSeq"], initial + i + 1)
        await observer.aclose()
        slow = session.watch()
        for i in range(32):
            session._append([{"id": "watch-marker", "value": i}])
        self.assertEqual(session._journal.seq, initial + 63)
        await self.error("slow-observer", 503, anext(slow))
        await self.exhausted(slow)
        self.assertFalse(session._watchers)

        inflight = session.watch()
        for i in range(31):
            session._append([{"id": "watch-marker", "value": i}])
        read = False

        def authorize(_access):
            nonlocal read
            if not read:
                read = True
                session._append([{"id": "watch-marker", "value": "over budget"}])
            return True

        session.authorize = authorize
        await self.error("slow-observer", 503, anext(inflight))
        await self.exhausted(inflight)
        session.authorize = lambda _: True
        result = await (await session.submit(request_id="r1", content="still works")).wait()
        self.assertEqual(result["status"], "completed")

    async def test_group_release_resets_material_budget_across_timely_notices(self):
        # 及时消费者的每条小材料交付不跨组累计:每条活动通知物化 4KiB 草稿的
        # 材料副本并在整组释放时归零;260 条 × 4KiB 累计跨过 1MiB 预算也不得
        # 把及时消费者误判为 slow-observer,观察继续到正常完成。
        chunk = "x" * 4096
        gate = asyncio.Event()
        protocol = StreamProtocol([script([delta("text", chunk)], "done", gate)])
        session = self.create(self.interactive(), protocol)
        watched = session.watch()
        await anext(watched)
        submission = await session.submit(request_id="r1", content="go")
        while True:
            item = await asyncio.wait_for(anext(watched), 2)
            if item["type"] == "delta":
                self.assertEqual(item["delta"]["text"], chunk)
                break
        for index in range(260):
            session._append([{"id": f"watch-material-{index}", "value": index}])
            item = await asyncio.wait_for(anext(watched), 2)
            self.assertEqual(item["type"], "activity")
            self.assertEqual(len(item["partials"]), 1)
            self.assertEqual(item["partials"][0]["blocks"],
                             [{"type": "text", "text": chunk}])
        gate.set()
        while not (item["type"] == "activity"
                   and item["conversations"][0]["status"] == "completed"):
            item = await asyncio.wait_for(anext(watched), 2)
        self.assertEqual(item["partials"], [])
        self.assertEqual((await submission.wait())["status"], "completed")
        await watched.aclose()
        await self.exhausted(watched)
        self.assertFalse(session._watchers)

    async def test_every_delivery_uses_current_dual_reads_and_fixed_owner(self):
        outcomes = ((False, "forbidden", 403),
                    (None, "authorization-unavailable", 503),
                    ("principal", "forbidden", 403),
                    ("close", "session-closed", 503))
        for delivery in ("initial", "activity"):
            for stage in (1, 2):
                for outcome, code, status in outcomes:
                    with self.subTest(delivery=delivery, stage=stage, outcome=outcome):
                        session = self.create(self.generation(), FakeProtocol())
                        observer = session.watch()
                        if delivery == "activity":
                            await anext(observer)
                            session._append([{"id": "watch-marker", "value": 1}])
                        before = self.unchanged(session)
                        calls = []

                        def authorize(access):
                            calls.append(copy.deepcopy(access))
                            if len(calls) != stage:
                                return True
                            if outcome == "principal":
                                session.principal["id"] = "different"
                            elif outcome == "close":
                                helpers.synchronous(session.close())
                            else:
                                return outcome
                            return True

                        session.authorize = authorize
                        await self.error(code, status, anext(observer))
                        self.assertEqual(len(calls), stage)
                        self.assertEqual(calls[0], {
                            "action": "read", "channel": "gen",
                            "sessionId": session.session_id,
                            "principal": PRINCIPAL, "sources": []})
                        self.assertEqual(self.unchanged(session), before)
                        self.assertFalse(session._watchers)
                        await self.exhausted(observer)
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        session._journal.records["session"]["owner"]["id"] = "replacement"
        session.principal["id"] = "replacement"
        await self.error("forbidden", 403, anext(observer))
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        await anext(observer)
        changed = copy.deepcopy(session._journal.records["session"])
        changed["owner"]["id"] = "new-owner"
        session._append([{"id": "session", "value": changed}])
        session.principal["id"] = "new-owner"
        await self.error("forbidden", 403, anext(observer))

    async def test_scope_errors_follow_base_read_and_cannot_leak_existence(self):
        session = self.create(self.interactive(), FakeProtocol())
        for scope in ("missing", "", [], 3):
            for allowed, code, status in ((False, "forbidden", 403),
                                           (None, "authorization-unavailable", 503),
                                           (True, "conversation-not-found" if scope == "missing"
                                            else "invalid-activity-scope", 404 if scope == "missing" else 400)):
                with self.subTest(scope=scope, allowed=allowed):
                    reads = []
                    session.authorize = lambda access: reads.append(access) or allowed
                    observer = session.watch(conversation_id=scope)
                    self.assertEqual(reads, [])
                    await self.error(code, status, anext(observer))
                    self.assertEqual(len(reads), 1)
                    self.assertFalse(session._watchers)
                    await self.exhausted(observer)
        # A legal request scope is now supported: an unknown input is reported
        # only after the first base read, with the same registration boundary.
        reads = []
        session.authorize = lambda access: reads.append(access) or True
        observer = session.watch(request_id="missing-input")
        self.assertEqual(reads, [])
        await self.error("input-not-found", 404, anext(observer))
        self.assertEqual(len(reads), 1)
        self.assertFalse(session._watchers)
        await self.exhausted(observer)

    async def test_single_advancer_callback_reentry_and_explicit_close(self):
        session = self.create(self.generation(), FakeProtocol())
        observer = session.watch()
        reentered = []

        def authorize(_access):
            with self.assertRaises(ServiceError) as caught:
                helpers.synchronous(anext(observer))
            reentered.append(caught.exception.code)
            return True

        session.authorize = authorize
        self.assertEqual((await anext(observer))["type"], "snapshot")
        self.assertEqual(reentered, ["invalid-watch-call"] * 2)
        session.authorize = lambda _: True
        pending = asyncio.create_task(anext(observer))
        await asyncio.sleep(0)
        await self.error("invalid-watch-call", 409, anext(observer))
        self.assertFalse(pending.done())
        session._append([{"id": "watch-marker", "value": 1}])
        self.assertEqual((await pending)["type"], "activity")
        await observer.aclose()
        for stage, decision in ((1, True), (2, True), (1, False), (2, None)):
            observer = session.watch()
            reads = 0

            def close_in_read(_access):
                nonlocal reads
                reads += 1
                if reads == stage:
                    helpers.synchronous(observer.aclose())
                    return decision
                return True

            session.authorize = close_in_read
            await self.exhausted(observer)
            self.assertEqual(reads, stage)
            await observer.aclose()
            self.assertFalse(session._watchers)

    async def test_idle_aclose_and_pending_cancellation_release_only_consumer(self):
        session = self.create(self.interactive(), PendingProtocol())
        submission = await session.submit(request_id="owner", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        for mode in ("close", "cancel"):
            observer = session.watch()
            await anext(observer)
            before = self.unchanged(session)
            pending = asyncio.create_task(anext(observer))
            await asyncio.sleep(0)
            if mode == "close":
                await observer.aclose()
                await observer.aclose()
                with self.assertRaises(StopAsyncIteration):
                    await pending
            else:
                pending.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await pending
            self.assertEqual(self.unchanged(session), before)
            self.assertFalse(submission._task.done())
            self.assertFalse(session._watchers)
            await self.exhausted(observer)
        session.protocol.release.set()
        self.assertEqual((await submission.wait())["status"], "completed")

    async def test_session_close_invalidates_buffer_before_business_join(self):
        session = self.create(self.interactive(), PendingProtocol())
        submission = await session.submit(request_id="owner", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        buffered, pending = session.watch(), session.watch()
        await anext(pending)
        waiting = asyncio.create_task(anext(pending))
        await asyncio.sleep(0)
        entered, release = asyncio.Event(), asyncio.Event()
        original_join = submission._join

        async def held_join(timeout):
            entered.set()
            await release.wait()
            return await original_join(timeout)

        with mock.patch.object(submission, "_join", side_effect=held_join):
            closing = asyncio.create_task(session.close())
            await asyncio.wait_for(entered.wait(), 2)
            self.assertFalse(closing.done())
            await self.error("session-closed", 503, waiting)
            await self.error("session-closed", 503, anext(buffered))
            await self.exhausted(buffered)
            self.assertFalse(session._watchers)
            release.set()
            await closing
        await self.exhausted(pending)
        with self.assertRaises(ServiceError) as caught:
            session.watch()
        self.assertEqual(caught.exception.code, "session-closed")
        # A queued completed terminal is also withheld once closing starts.
        other = self.create(self.generation(), FakeProtocol())
        observer = other.watch()
        await (await other.submit(request_id="done", content="go")).wait()
        await other.close()
        await self.error("session-closed", 503, anext(observer))
        await self.exhausted(observer)

    async def test_rejected_batches_and_projection_failures_do_not_change_business(self):
        session = self.create(self.generation(), PendingProtocol())
        submitted = await session.submit(request_id="owner", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        observer = session.watch()
        await anext(observer)
        waiting = asyncio.create_task(anext(observer))
        await asyncio.sleep(0)
        before = self.unchanged(session)
        for batch, code in (([{"id": "bad/id", "value": 1}], "invalid-change"),
                            ([{"id": "large", "value": "x" * (1024 * 1024)}],
                             "record-too-large")):
            with self.assertRaises(ServiceError) as caught:
                session._append(batch)
            self.assertEqual(caught.exception.code, code)
        request_key = next(key for key in session._journal.records if key.startswith("request:"))
        request = session._journal.records[request_key]
        body = "x" * 10000
        with mock.patch.object(response_storage, "_write_body",
                               side_effect=ServiceError("storage-failed", 503)) as write:
            with self.assertRaises(ServiceError):
                session._append([{"id": request_key, "value": {**request, "result": {
                    "text": body, "blocks": [{"type": "text", "text": body}],
                    "stop": "stop"}}}])
        self.assertEqual(write.call_count, 1)
        self.assertEqual(self.unchanged(session), before)
        await asyncio.sleep(0)
        self.assertFalse(waiting.done())
        session.protocol.release.set()
        self.assertEqual((await submitted.wait())["status"], "completed")
        await waiting
        await observer.aclose()

        session = self.create(self.generation(), FakeProtocol())
        observer, healthy = session.watch(), session.watch()
        with mock.patch("solaris_agent.session.watch.session_activity", side_effect=RuntimeError):
            await self.error("observation-failed", 503, anext(observer))
        self.assertEqual((await anext(healthy))["type"], "snapshot")
        with mock.patch("solaris_agent.session.watch.activity._runtime", side_effect=RuntimeError):
            seq = session._append([{"id": "marker", "value": 1}])
        self.assertEqual(session._journal.seq, seq)
        await self.error("observation-failed", 503, anext(healthy))
        await self.exhausted(healthy)
        await self.exhausted(observer)
        with mock.patch("solaris_agent.session.watch.activity._runtime",
                        side_effect=AssertionError("no observer capture")) as capture:
            seq = session._append([{"id": "marker", "value": "no subscribers"}])
        self.assertEqual(session._journal.seq, seq)
        capture.assert_not_called()
        faulted = session.watch()
        await anext(faulted)
        waiting = asyncio.create_task(anext(faulted))
        await asyncio.sleep(0)
        before_seq = session._journal.seq
        with mock.patch.object(journal_module.os, "fsync", side_effect=OSError("refused")):
            with self.assertRaises(ServiceError):
                session._append([{"id": "marker", "value": 2}])
        with self.assertRaises(ServiceError):
            session._append([{"id": "marker", "value": 3}])
        self.assertEqual(session._journal.seq, before_seq)
        self.assertTrue(session._journal._faulted)
        self.assertFalse(waiting.done())
        await faulted.aclose()
        with self.assertRaises(StopAsyncIteration):
            await waiting

    async def test_fixed_branch_real_conversation_loop_rounds_and_cold_zero_execution(self):
        def activity_views(session, items, *, previous=None, scope=None):
            views = []
            for item in items:
                if item["type"] in ("snapshot", "activity"):
                    previous = item
                    views.append(item)
                    continue
                self.assertEqual(item["type"], "tool")
                self.assertEqual(set(item), {
                    "type", "sessionId", "commitSeq", "conversationId",
                    "turnId", "callRef", "name", "status", "startedAt",
                    "finishedAt", "argsDigest"})
                self.assertIsNotNone(previous)
                self.assertEqual(item["commitSeq"], previous["commitSeq"])
                self.assertEqual(item["sessionId"], session.session_id)
                if scope is not None:
                    self.assertEqual(item["conversationId"], scope)
                producer = next(row for row in previous["conversations"]
                                if row["conversationId"] == item["conversationId"])
                self.assertEqual(item["turnId"], producer["turnId"])
                records = session._journal.snapshot(until_seq=previous["commitSeq"])
                call = records["call:" + item["callRef"]]
                self.assertEqual(call["turnId"], producer["turnId"])
                self.assertEqual(call["requestId"],
                                 records["turn:" + producer["turnId"]]["requestId"])
                self.assertEqual(item["name"], call["name"])
            return views

        session = self.create(self.interactive(), FakeProtocol())
        start = session.safe_points()["items"][0]
        await (await session.submit(request_id="a", content="a")).wait()
        await session.when_idle()
        a = session.activity()
        observer = session.watch()
        cid = a["conversations"][0]["conversationId"]
        scoped = session.watch(conversation_id=cid)
        await anext(observer)
        await anext(scoped)
        branch = session.view()["branch"]
        session.rewind(operation_id="fork", point_id=start["pointId"], expected_head=branch)
        rewind_seq = session._journal.seq
        await (await session.submit(request_id="b", content="b")).wait()
        await session.when_idle()
        for current in (observer, scoped):
            notices = await self.through(current, session._journal.seq)
            self.assertEqual(notices[0]["commitSeq"], rewind_seq)
            self.assertTrue(all(item["requests"] == a["requests"] for item in notices))
            self.assertTrue(all(item["conversations"] == a["conversations"] for item in notices))
            await current.aclose()
        b_ref = session.activity()["requests"][0]["requestRef"]
        self.assertNotEqual(b_ref, a["requests"][0]["requestRef"])

        async def direct(_state, ctx):
            ctx.finish(await ctx.request("direct", "direct", "go"))

        flow = self.create(self.program(direct), FakeProtocol())
        observed = flow.watch()
        await anext(observed)
        await (await flow.submit(request_id="direct", content="go")).wait()
        notices = await self.through(observed, flow._journal.seq)
        self.assertTrue(all(item["conversations"] == [] for item in notices))
        self.assertIsNone(notices[-1]["requests"][0]["conversationId"])
        await observed.aclose()

        gate = asyncio.Event()

        async def parallel(_state, ctx):
            ctx.finish(await asyncio.gather(
                ctx.investigate("one", "probe", "one"),
                ctx.investigate("two", "probe", "two")))

        lane = Lane([(gate, tool_result(("end", '{"answer":"one"}'))),
                     (gate, tool_result(("end", '{"answer":"two"}')))])
        parallel_session = self.create(self.program(parallel), lane)
        submitted = await parallel_session.submit(request_id="roots", content="go")
        await self.until(lambda: lane.streams == 2)
        roots = parallel_session.activity()["conversations"]
        self.assertEqual(len(roots), 2)
        cid = roots[0]["conversationId"]
        observed = parallel_session.watch(conversation_id=cid)
        snapshot = await anext(observed)
        self.assertEqual([row["conversationId"] for row in snapshot["conversations"]], [cid])
        self.assertTrue(all(row["conversationId"] == cid for row in snapshot["requests"]))
        gate.set()
        await submitted.wait()
        notices = await self.through(observed, parallel_session._journal.seq)
        views = activity_views(parallel_session, notices,
                               previous=snapshot, scope=cid)
        self.assertTrue(all([row["conversationId"] for row in item["conversations"]] == [cid]
                            for item in views))
        self.assertTrue(all(row["conversationId"] == cid
                            for item in views for row in item["requests"]))
        await observed.aclose()

        async def investigate(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        channel = self.program(investigate)
        original = self.create(channel, PendingProtocol())
        await original.submit(request_id="old", content="go")
        await asyncio.wait_for(original.protocol.started.wait(), 2)
        old_id = original.activity()["conversations"][0]["conversationId"]
        recovered = self.cold_copy(original, channel,
                                   Lane([tool_result(("end", '{"answer":"new"}'))]))
        observed = recovered.watch(conversation_id=old_id)
        previous = await anext(observed)
        self.assertEqual(previous["conversations"][0]["conversationId"], old_id)
        self.assertTrue(recovered.recover())
        self.assertEqual((await recovered._submissions["old"].wait())["status"], "completed")
        new_id = recovered.activity()["conversations"][0]["conversationId"]
        self.assertNotEqual(new_id, old_id)
        while True:
            try:
                item = await asyncio.wait_for(anext(observed), 2)
            except ServiceError as error:
                self.assertEqual((error.code, error.status), ("conversation-not-found", 404))
                break
            views = activity_views(recovered, [item],
                                   previous=previous, scope=old_id)
            for view in views:
                self.assertEqual(view["conversations"][0]["conversationId"], old_id)
                self.assertTrue(all(row["conversationId"] == old_id
                                    for row in view["requests"]))
                previous = view
        await self.exhausted(observed)

        clock = FakeClock()
        time_util.use_clock(clock)
        channel = self.program(investigate, kind="loop")
        lane = Lane([tool_result(("end", '{"answer":"one"}')),
                     tool_result(("end", '{"answer":"two"}'))])
        loop = self.create(channel, lane)
        observed = loop.watch()
        previous = await anext(observed)
        await (await loop.submit(request_id="first", content="go")).wait()
        notices = await self.through(observed, loop._journal.seq)
        views = activity_views(loop, notices, previous=previous)
        previous = views[-1]
        first_cid = previous["conversations"][0]["conversationId"]
        old_scope = loop.watch(conversation_id=first_cid)
        old_snapshot = await anext(old_scope)
        self.assertEqual(old_snapshot["conversations"][0]["conversationId"], first_cid)
        fixed_records = loop._journal.snapshot(until_seq=old_snapshot["commitSeq"])
        old_turn = old_snapshot["conversations"][0]["turnId"]
        selected_refs = [key[len("call:"):] for key, value in fixed_records.items()
                         if key.startswith("call:") and value["turnId"] == old_turn]
        for ref in selected_refs:
            item = await anext(old_scope)
            activity_views(loop, [item], previous=old_snapshot, scope=first_cid)
            self.assertEqual((item["callRef"], item["status"]), (ref, "completed"))
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await loop.when_idle()
        notices = await self.through(observed, loop._journal.seq)
        views = activity_views(loop, notices, previous=previous)
        self.assertNotEqual(views[-1]["conversations"][0]["conversationId"], first_cid)
        await self.error("conversation-not-found", 404, anext(old_scope))
        await observed.aclose()

        live = self.create(self.interactive(), PendingProtocol())
        await live.submit(request_id="pending", content="go")
        await asyncio.wait_for(live.protocol.started.wait(), 2)
        cold_protocol = mock.Mock()
        cold = self.cold_copy(live, self.interactive(), cold_protocol)
        before = self.unchanged(cold)
        with mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(cold, "_append", side_effect=AssertionError), \
                mock.patch.object(cold._journal, "append", side_effect=AssertionError), \
                mock.patch.object(evidence, "read", side_effect=AssertionError), \
                mock.patch.object(Path, "read_bytes", side_effect=AssertionError), \
                mock.patch.object(Path, "read_text", side_effect=AssertionError), \
                mock.patch("solaris_agent.session.session.now", side_effect=AssertionError), \
                mock.patch.object(time_util, "now", side_effect=AssertionError), \
                mock.patch.object(time_util, "call_later", side_effect=AssertionError):
            observed = cold.watch()
            initial = await anext(observed)
            self.assertEqual(initial["requests"][0]["status"], "unknown")
            self.assertEqual(initial["conversations"][0]["status"], "blocked")
            await observed.aclose()
        cold_protocol.stream.assert_not_called()
        self.assertEqual(self.unchanged(cold), before)
