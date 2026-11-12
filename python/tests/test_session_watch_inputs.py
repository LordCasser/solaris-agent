"""Real Session/Journal observation of one original input at fixed versions."""

import asyncio
import copy
import json
import unittest

from solaris_agent import ServiceError, define_tool
from solaris_agent.util import time as time_util

from . import test_session_usage as helpers
from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL
from .test_delegation import text_result, tool_result
from .test_input_projection import TwoStepProtocol
from .test_loop import FakeClock
from .test_workflow import FETCH_SCHEMA, ScriptProtocol


class SessionWatchInputTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    generation = helpers.SessionUsageTests.generation
    interactive = helpers.SessionUsageTests.interactive
    program = helpers.SessionUsageTests.program
    unchanged = helpers.SessionUsageTests.unchanged
    assert_error = helpers.SessionUsageTests.assert_error

    async def error(self, code, status, operation):
        with self.assertRaises(ServiceError) as caught:
            await operation
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    async def exhausted(self, observer):
        with self.assertRaises(StopAsyncIteration):
            await anext(observer)

    async def drain(self, observer, limit=40):
        events = []
        for _ in range(limit):
            events.append(await asyncio.wait_for(anext(observer), 2))
            if events[-1]["type"] == "result":
                break
        return events

    async def event(self, observer):
        return await asyncio.wait_for(anext(observer), 2)

    async def submit(self, session, request_id="r1"):
        submitted = await session.submit(request_id=request_id, content="private input")
        result = await submitted.wait()
        await session.when_idle()
        return result

    def tool(self, *, pad=0):
        return define_tool(
            name="fetch", description="Original material.",
            parameters=FETCH_SCHEMA, sources=["original-source"],
            parse=(lambda value: {**value, "pad": "x" * pad}) if pad else None,
            execute=lambda _: {"secret": True})

    def checkpoint(self, session, *, progress=None, cache=0):
        """Reader fixture: one legal committed checkpoint revision."""
        value = copy.deepcopy(session._workflow)
        if progress is None:
            value["saved"] = {**value.get("saved", {}), "cache": cache}
        else:
            value["progress"] = copy.deepcopy(progress)
        batch = [{"id": "workflow", "value": value}]
        session._append(batch)
        session._apply_batch(batch)
        return session._journal.seq

    async def test_generation_initial_progress_and_result_share_fixed_versions(self):
        protocol = PendingProtocol()
        session = self.create(self.generation(), protocol)
        submitted = await session.submit(request_id="r1", content="private input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        before = self.unchanged(session)
        reads = []
        session.authorize = lambda access: reads.append(access) or True
        observer = session.watch(request_id="r1")
        self.assertEqual(reads, [])
        self.assertIs(aiter(observer), observer)
        initial = await self.event(observer)
        self.assertEqual(set(initial), {"type", "input"})
        self.assertEqual(initial["type"], "snapshot")
        view = initial["input"]
        self.assertEqual((view["requestId"], view["status"]), ("r1", "working"))
        self.assertEqual(view["progress"], {"phase": "generating"})
        self.assertEqual(view["commitSeq"], session._journal.seq)
        # An unrelated committed seq inside the same stage is not progress.
        session._append([{"id": "watch-marker", "value": 1}])
        marker = session._journal.seq
        protocol.release.set()
        events = await self.drain(observer)
        self.assertEqual([item["type"] for item in events],
                         ["progress", "progress", "result"])
        self.assertNotIn(marker, [item["input"]["commitSeq"] for item in events])
        self.assertEqual(events[0]["input"]["progress"], {"phase": "validating"})
        result = await submitted.wait()
        self.assertEqual(events[1]["input"]["status"], "completed")
        self.assertEqual(events[1]["input"]["output"], result["output"])
        self.assertEqual(events[2]["input"], events[1]["input"])
        self.assertEqual(events[1]["input"]["commitSeq"], session._journal.seq)
        self.assertNotIn("partial", events[1])
        self.assertEqual(set(events[2]), {"type", "input"})
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
        self.assertTrue(all(access["sources"] == [] and "tool" not in access
                            for access in reads))
        # Observation itself never appends.
        self.assertEqual(session.find_input("r1")["output"], result["output"])

    async def test_workflow_progress_is_committed_stage_not_request_cache(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def advance(_state, context):
            entered.set()
            await release.wait()
            context.finish("done")
        session = self.create(self.program(advance), FakeProtocol())
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        observer = session.watch(request_id="r1")
        initial = await self.event(observer)
        self.assertEqual((initial["type"], initial["input"]["status"],
                          initial["input"]["progress"]),
                         ("snapshot", "working", {"phase": "workflow"}))
        # Request cache and candidate revisions keep the same public stage.
        cached = self.checkpoint(session, cache=1)
        self.checkpoint(session, cache=2)
        progress_seq = self.checkpoint(session, progress={"steps": [3]})
        event = await self.event(observer)
        self.assertEqual((event["type"], event["input"]["commitSeq"]),
                         ("progress", progress_seq))
        self.assertNotEqual(event["input"]["commitSeq"], cached)
        self.assertEqual(event["input"]["progress"],
                         {"phase": "workflow", "details": {"steps": [3]}})
        release.set()
        events = await self.drain(observer)
        self.assertEqual([item["type"] for item in events], ["progress", "result"])
        self.assertEqual((events[0]["input"]["status"], events[0]["input"]["output"]),
                         ("completed", "done"))
        self.assertEqual([item["input"]["commitSeq"] for item in events],
                         [session._journal.seq] * 2)
        await self.exhausted(observer)
        self.assertEqual((await submitted.wait())["status"], "completed")

    async def test_boolean_and_numeric_progress_keep_json_identity(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def advance(_state, context):
            entered.set()
            await release.wait()
            context.finish("done")
        session = self.create(self.program(advance), FakeProtocol())
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        observer = session.watch(request_id="r1")
        await self.event(observer)
        # A saved false and a saved 0 are different public values, while 1 and
        # 1.0 are the same JSON number.
        self.checkpoint(session, progress=False)
        false = await self.event(observer)
        self.assertIs(false["input"]["progress"]["details"], False)
        self.checkpoint(session, progress=0)
        zero = await self.event(observer)
        self.assertEqual(zero["input"]["progress"]["details"], 0)
        self.assertIs(type(zero["input"]["progress"]["details"]), int)
        self.checkpoint(session, progress=1)
        self.assertEqual((await self.event(observer))["input"]["progress"]["details"], 1)
        self.checkpoint(session, progress=1.0)
        release.set()
        events = await self.drain(observer)
        # 1 and 1.0 are the same number, so only the terminal stage follows.
        self.assertEqual([item["type"] for item in events], ["progress", "result"])
        self.assertEqual([item["input"]["status"] for item in events],
                         ["completed", "completed"])
        await self.exhausted(observer)
        await submitted.wait()

        session = self.create(self.generation(), FakeProtocol())
        result = await self.submit(session)
        observer = session.watch(request_id="r1")
        fixed = session._journal.seq
        session._append([{"id": "watch-marker", "value": "later"}])
        snapshot = await self.event(observer)
        self.assertEqual((snapshot["type"], snapshot["input"]["commitSeq"]),
                         ("snapshot", fixed))
        self.assertEqual(snapshot["input"]["output"], result["output"])
        terminal = await self.event(observer)
        self.assertEqual((terminal["type"], terminal["input"]),
                         ("result", snapshot["input"]))
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
        self.assertEqual(session._journal.seq, fixed + 1)
        self.assertEqual(session.find_input("r1")["output"], result["output"])

    async def test_interactive_queued_steer_and_discard_keep_each_input(self):
        protocol = TwoStepProtocol()
        session = self.create(self.interactive(), protocol)
        owner = await session.submit(request_id="owner", content="private input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        queued = await session.submit(request_id="queued", content="next")
        watched = session.watch(request_id="steer")
        waiting = session.watch(request_id="queued")
        first = await self.event(watched)
        self.assertEqual((first["type"], first["input"]["requestId"],
                          first["input"]["delivery"], first["input"]["progress"]),
                         ("snapshot", "steer", "queued", {"phase": "queued"}))
        self.assertIsNone(first["partial"])
        self.assertEqual((await self.event(waiting))["input"]["delivery"], "queued")
        protocol.release.set()
        await asyncio.wait_for(protocol.second_started.wait(), 2)
        claimed = await self.event(watched)
        self.assertEqual((claimed["type"], claimed["input"]["requestId"],
                          claimed["input"]["delivery"],
                          claimed["message"]["role"],
                          claimed["message"]["content"]),
                         ("message", "steer", "included", "user", "focus"))
        self.assertNotIn("partial", claimed)
        included = await self.event(watched)
        self.assertEqual((included["type"], included["input"]["requestId"],
                          included["input"]["delivery"], included["input"]["status"]),
                         ("snapshot", "steer", "included", "working"))
        self.assertIsNone(included["partial"])
        self.assertIn("turnId", included["input"])
        await session.cancel()
        for submission in (owner, steer, queued):
            await submission.wait()
        shared = await self.drain(watched)
        self.assertTrue(all(item["input"]["requestId"] == "steer" for item in shared))
        self.assertTrue(all(item["type"] == "snapshot" for item in shared[:-1]))
        self.assertEqual((shared[-1]["type"], shared[-1]["input"]["status"],
                          shared[-1]["input"]["cancelRequested"]),
                         ("result", "cancelled", True))
        discarded = await self.drain(waiting)
        self.assertTrue(all(item["input"]["requestId"] == "queued"
                            for item in discarded))
        self.assertEqual((discarded[-1]["type"], discarded[-1]["input"]["status"],
                          discarded[-1]["input"]["delivery"]),
                         ("result", "discarded", "discarded"))
        await self.exhausted(watched)
        await self.exhausted(waiting)

    async def test_blocked_stays_recoverable_until_a_terminal_result(self):
        session = self.create(self.generation(), FakeProtocol())
        session.authorize = lambda access: None if access["action"] == "execute" else True
        self.assertEqual((await self.submit(session))["status"], "blocked")
        session.authorize = lambda _: True
        observer = session.watch(request_id="r1")
        blocked = await self.event(observer)
        self.assertEqual((blocked["input"]["status"], blocked["input"]["error"]["code"]),
                         ("blocked", "authorization-unavailable"))
        pending = asyncio.create_task(anext(observer))
        await asyncio.sleep(0)
        self.assertFalse(pending.done())
        await session.cancel()
        resumed = await pending
        self.assertEqual((resumed["type"], resumed["input"]["status"]),
                         ("progress", "cancelled"))
        terminal = await self.event(observer)
        self.assertEqual((terminal["type"], terminal["input"]["status"]),
                         ("result", "cancelled"))
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
        self.assertEqual(session.protocol.calls, 0)

    async def test_old_branch_and_old_loop_round_keep_the_original_input(self):
        session = self.create(self.interactive(), FakeProtocol())
        start = session.safe_points()["items"][0]
        await self.submit(session)
        branch = session.view()["branch"]
        observer = session.watch(request_id="r1")
        session.rewind(operation_id="fork", point_id=start["pointId"],
                       expected_head=branch)
        await self.submit(session, "other")
        events = await self.drain(observer)
        self.assertEqual([item["type"] for item in events], ["snapshot", "result"])
        self.assertEqual(events[0]["input"]["branchId"], branch["branchId"])
        self.assertTrue(all(item["input"]["requestId"] == "r1" for item in events))
        await self.exhausted(observer)

        clock = FakeClock()
        time_util.use_clock(clock)
        holder = {}
        async def advance(_state, context):
            self.checkpoint(holder["session"],
                            progress={"steps": [context._record["requestId"]]})
            context.finish({"request": context._record["requestId"]})
        looped = self.create(self.program(advance, kind="loop"), FakeProtocol())
        holder["session"] = looped
        await self.submit(looped, "first")
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await looped.when_idle()
        second = next(rid for rid in looped._inputs if rid != "first")
        watched = looped.watch(request_id="first")
        events = await self.drain(watched)
        self.assertEqual([item["type"] for item in events], ["snapshot", "result"])
        self.assertEqual(events[0]["input"]["source"], "external")
        self.assertEqual(events[0]["input"]["progress"]["details"], {"steps": ["first"]})
        self.assertEqual(events[0]["input"]["commitSeq"], looped._journal.seq)
        await self.exhausted(watched)
        self.assertEqual(looped.find_input(second)["source"], "schedule")

    async def test_scope_conflicts_and_unknown_input_after_base_read(self):
        session = self.create(self.interactive(), FakeProtocol())
        reads = []
        session.authorize = lambda access: reads.append(access) or True
        self.assert_error("invalid-activity-scope", 400,
                          lambda: session.watch(request_id="r1",
                                                conversation_id="c1"))
        for value in ("", ".", "bad/id", "x" * 129, 3, True, []):
            self.assert_error("invalid-request-id", 400,
                              lambda: session.watch(request_id=value))
        self.assertEqual(reads, [])
        self.assertFalse(session._watchers)
        outcomes = ((False, "forbidden", 403),
                    (None, "authorization-unavailable", 503),
                    (True, "input-not-found", 404))
        for allowed, code, status in outcomes:
            with self.subTest(code=code):
                reads.clear()
                session.authorize = lambda access: reads.append(access) or allowed
                observer = session.watch(request_id="missing")
                self.assertEqual(reads, [])
                await self.error(code, status, anext(observer))
                self.assertEqual(len(reads), 1)
                self.assertEqual(reads[0], {"action": "read", "channel": "chat",
                                            "sessionId": session.session_id,
                                            "principal": PRINCIPAL, "sources": []})
                self.assertFalse(session._watchers)
                await self.exhausted(observer)

    async def test_initial_authorization_reentry_cannot_precede_the_snapshot(self):
        protocol = PendingProtocol()
        session = self.create(self.generation(), protocol)
        submitted = await session.submit(request_id="r1", content="private input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        fixed = session._journal.seq
        observer = session.watch(request_id="r1")
        entered = []

        def authorize(_access):
            if not entered:
                entered.append(True)
                session._append([{"id": "watch-marker", "value": "reentrant"}])
            return True

        session.authorize = authorize
        initial = await self.event(observer)
        self.assertEqual((initial["type"], initial["input"]["commitSeq"]),
                         ("snapshot", fixed))
        self.assertEqual(session._journal.seq, fixed + 1)
        session.authorize = lambda _: True
        protocol.release.set()
        events = await self.drain(observer)
        self.assertTrue(events)
        self.assertNotIn(fixed + 1, [item["input"]["commitSeq"] for item in events])
        self.assertEqual(events[-1]["type"], "result")
        self.assertEqual(events[-1]["input"]["commitSeq"], session._journal.seq)
        await self.exhausted(observer)
        await submitted.wait()

    async def test_each_delivery_reauthorizes_and_close_or_aclose_wins(self):
        outcomes = ((False, "forbidden", 403),
                    (None, "authorization-unavailable", 503),
                    ("principal", "forbidden", 403),
                    ("close", "session-closed", 503))
        for stage in (1, 2):
            for outcome, code, status in outcomes:
                with self.subTest(stage=stage, outcome=outcome):
                    session = self.create(self.generation(), FakeProtocol())
                    await self.submit(session)
                    observer = session.watch(request_id="r1")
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
                    before = self.unchanged(session)
                    await self.error(code, status, anext(observer))
                    self.assertEqual(len(calls), stage)
                    self.assertEqual(calls[0], {
                        "action": "read", "channel": "gen",
                        "sessionId": session.session_id,
                        "principal": PRINCIPAL, "sources": []})
                    self.assertFalse(session._watchers)
                    await self.exhausted(observer)
                    if outcome != "close":
                        self.assertEqual(self.unchanged(session), before)

        # The result event is authorized again after the snapshot was delivered.
        session = self.create(self.generation(), FakeProtocol())
        await self.submit(session)
        observer = session.watch(request_id="r1")
        await self.event(observer)
        before = self.unchanged(session)
        session.authorize = lambda access: False
        await self.error("forbidden", 403, anext(observer))
        self.assertEqual(self.unchanged(session), before)
        await self.exhausted(observer)

        for stage in (1, 2):
            session = self.create(self.generation(), FakeProtocol())
            await self.submit(session)
            observer = session.watch(request_id="r1")
            reads = 0

            def close_in_read(_access):
                nonlocal reads
                reads += 1
                if reads < stage:
                    return True
                helpers.synchronous(observer.aclose())
                return False

            session.authorize = close_in_read
            await self.exhausted(observer)
            self.assertEqual(reads, stage)
            self.assertFalse(session._watchers)

    async def test_material_revocation_is_checked_on_each_delivered_event(self):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"original"}')),
            text_result("output")]), tools=[self.tool()])
        await self.submit(session)
        observer = session.watch(request_id="r1")
        snapshot = await self.event(observer)
        self.assertEqual(snapshot["input"]["output"], "output")
        reads = []
        session.authorize = lambda access: (reads.append(copy.deepcopy(access))
                                            or access.get("sources") != ["original-source"])
        before = self.unchanged(session)
        await self.error("forbidden", 403, anext(observer))
        self.assertTrue(any(access.get("sources") == ["original-source"]
                            for access in reads))
        self.assertEqual(self.unchanged(session), before)
        await self.exhausted(observer)

    async def test_aclose_between_group_events_withholds_the_result(self):
        session = self.create(self.generation(), FakeProtocol())
        await self.submit(session)
        observer = session.watch(request_id="r1")
        before = self.unchanged(session)
        self.assertEqual((await self.event(observer))["type"], "snapshot")
        await observer.aclose()
        await observer.aclose()
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
        self.assertEqual(self.unchanged(session), before)
        session._append([{"id": "watch-marker", "value": 1}])
        await self.exhausted(observer)

    async def test_terminal_group_overflows_and_withholds_the_queued_terminal(self):
        protocol = PendingProtocol()
        session = self.create(self.generation(), protocol)
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        observer = session.watch(request_id="r1")
        fixed = session._journal.seq
        for i in range(31):
            session._append([{"id": "watch-marker", "value": i}])
        protocol.release.set()
        await submitted.wait()
        self.assertGreaterEqual(session._journal.seq, fixed + 32)
        await self.error("slow-observer", 503, anext(observer))
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
        self.assertEqual(session.find_input("r1")["status"], "completed")

        session = self.create(self.generation(), PendingProtocol())
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        observer = session.watch(request_id="r1")
        await self.event(observer)
        pending = asyncio.create_task(anext(observer))
        await asyncio.sleep(0)
        await self.error("invalid-watch-call", 409, anext(observer))
        self.assertFalse(pending.done())
        await observer.aclose()
        with self.assertRaises(StopAsyncIteration):
            await pending
        self.assertFalse(session._watchers)
        # A cancelled pending delivery also releases only this observation.
        waiting = session.watch(request_id="r1")
        await self.event(waiting)
        cancelled = asyncio.create_task(anext(waiting))
        await asyncio.sleep(0)
        cancelled.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await cancelled
        self.assertFalse(session._watchers)
        session.protocol.release.set()
        self.assertEqual((await submitted.wait())["status"], "completed")

    async def test_material_body_budget_counts_retained_artifact_bytes(self):
        # One prepared value is capped at 1 MiB, so the retained copies of the
        # whole group decide the body budget: the raw artifact bytes and the
        # decoded prepared copy of one call still fit, two no longer do.
        size = 500 * 1024
        for calls, expected in ((1, None), (2, "slow-observer")):
            with self.subTest(calls=calls):
                session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
                    tool_result(*[("fetch", json.dumps({"q": str(index)}))
                                  for index in range(calls)]),
                    text_result("output")]), tools=[self.tool(pad=size)])
                await self.submit(session)
                prepared = [call["prepared"] for call in session._calls.values()]
                self.assertEqual(len(prepared), calls)
                self.assertEqual(len({value["preparedRef"] for value in prepared}),
                                 calls)
                self.assertTrue(all(set(value) == {"preparedRef", "bytes"}
                                    for value in prepared))
                observer = session.watch(request_id="r1")
                if expected is None:
                    snapshot = await self.event(observer)
                    self.assertEqual(snapshot["input"]["output"], "output")
                    self.assertEqual((await self.event(observer))["type"], "result")
                    await self.exhausted(observer)
                else:
                    await self.error(expected, 503, anext(observer))
                    await self.exhausted(observer)
                    self.assertFalse(session._watchers)
                    self.assertEqual(session.find_input("r1")["output"], "output")

    async def test_shared_prepared_ref_retains_one_decoded_body(self):
        # Content-addressed arguments let several callRefs share one saved
        # body. That body is one raw artifact and one decoded value for the
        # whole delivery, so the budget measures what is retained rather than
        # how many calls reused it.
        size = 500 * 1024
        for calls in (2, 3):
            with self.subTest(calls=calls):
                session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
                    tool_result(*[("fetch", '{"q":"same"}')
                                  for _ in range(calls)]),
                    text_result("output")]), tools=[self.tool(pad=size)])
                await self.submit(session)
                refs = {call["callRef"] for call in session._calls.values()}
                prepared = [call["prepared"] for call in session._calls.values()]
                self.assertEqual(len(refs), calls)
                self.assertEqual(len(prepared), calls)
                self.assertEqual(len({value["preparedRef"] for value in prepared}), 1)
                saved = prepared[0]["bytes"]
                observer = session.watch(request_id="r1")
                snapshot = await self.event(observer)
                self.assertEqual(snapshot["input"]["output"], "output")
                material = observer._material
                values = list(material.prepared.values())
                self.assertEqual(len(values), calls)
                self.assertEqual(len({id(value) for value in values}), 1)
                self.assertEqual(len(material.artifact_data), 1)
                self.assertEqual(observer._material_bytes, 2 * saved)
                self.assertLessEqual(observer._material_bytes, 1024 * 1024)
                self.assertEqual((await self.event(observer))["type"], "result")
                await self.exhausted(observer)
                self.assertFalse(session._watchers)

    async def test_shared_prepared_ref_body_over_budget_withholds_the_snapshot(self):
        # Sharing a ref never relaxes the per-input cap: one saved body still
        # pays its raw bytes and its one decoded value, so half the budget plus
        # that value fails before any snapshot is delivered.
        size = 530 * 1024
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"single"}')),
            text_result("output")]), tools=[self.tool(pad=size)])
        await self.submit(session)
        prepared = [call["prepared"] for call in session._calls.values()]
        self.assertEqual(len(prepared), 1)
        self.assertGreater(2 * prepared[0]["bytes"], 1024 * 1024)
        observer = session.watch(request_id="r1")
        await self.error("slow-observer", 503, anext(observer))
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
        self.assertEqual(session.find_input("r1")["output"], "output")


if __name__ == "__main__":
    unittest.main()
