"""Checkpoint cache ownership through real sampling and fixed-head continuation."""

import asyncio
import copy
import unittest
from unittest.mock import patch

from solaris_agent import ServiceError, WorkflowContext
from solaris_agent.records import checkpoint
from solaris_agent.session import history

from . import test_progress_initial as initial_helpers
from .test_workflow import ScriptProtocol, text_result


class CheckpointInputRefTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = initial_helpers.ProgressInitialTests.asyncSetUp
    asyncTearDown = initial_helpers.ProgressInitialTests.asyncTearDown
    channel = initial_helpers.ProgressInitialTests.channel
    create = initial_helpers.ProgressInitialTests.create
    batches = initial_helpers.ProgressInitialTests.batches

    def snapshot(self, session):
        return (session._journal.seq, session._journal.path.read_bytes(),
                copy.deepcopy(session._workflow), tuple(session._inputs),
                tuple(session._submissions))

    def fork(self, session, point, operation):
        return session.rewind(
            operation_id=operation, point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))["branch"]

    def test_pure_binding_validation_and_independent_records(self):
        legacy = checkpoint.with_request(checkpoint.initial_record({"v": []}),
                                         "old", "cached")
        legacy["progress"] = {"business": []}
        self.assertIs(checkpoint.checked_workflow(legacy), legacy)
        bound = checkpoint.bind_input(legacy, "A")
        self.assertEqual(bound["inputRef"], "A")
        self.assertNotIn("inputRef", legacy)
        self.assertEqual(checkpoint.bind_input(bound, "A"), bound)
        continued = checkpoint.bind_input(bound, "B", "A")
        self.assertEqual(continued["inputRef"], "B")
        self.assertEqual(bound["inputRef"], "A")
        self.assertEqual(checkpoint.bind_input(legacy, "B", "A"), legacy)
        bound["state"]["v"].append("mutated")
        bound["progress"]["business"].append("mutated")
        self.assertEqual(legacy["state"], {"v": []})
        self.assertEqual(legacy["progress"], {"business": []})
        self.assertEqual(continued["state"], {"v": []})
        for value in (None, "", False, 1, [], {}):
            with self.subTest(value=value):
                bad = {**legacy, "inputRef": value}
                for call in (lambda: checkpoint.checked_workflow(bad),
                             lambda: checkpoint.bind_input(bad, "A")):
                    with self.assertRaises(ServiceError) as raised:
                        call()
                    self.assertEqual((raised.exception.code,
                                      raised.exception.status),
                                     ("corrupt-session", 503))
        for call in (lambda: checkpoint.bind_input(continued, "C"),
                     lambda: checkpoint.bind_input(continued, "C", "A")):
            with self.assertRaises(ServiceError) as raised:
                call()
            self.assertEqual(raised.exception.code, "corrupt-session")

    async def test_request_cache_save_finish_and_cold_keep_exact_owner_same_batch(self):
        projected, initial, advances = [], [], []
        protocol = ScriptProtocol([text_result("cached")])
        session = None

        def progress(value):
            projected.append(copy.deepcopy(value))
            return {"saved": copy.deepcopy(value["saved"])}

        async def advance(value, ctx):
            advances.append(value)
            if not value["saved"]:
                self.assertNotIn("inputRef", value)
                self.assertEqual(await ctx.request("direct", "probe"), "cached")
                before = self.snapshot(session)
                self.assertEqual(await ctx.request("direct", "probe"), "cached")
                self.assertEqual(self.snapshot(session), before)
                self.assertEqual(len(projected), 1)
                ctx.save("phase")
            else:
                self.assertEqual(value["inputRef"], "canonical-A")
                ctx.finish("done")

        channel = self.channel("workflow", advance, progress=progress,
                               initial=lambda value: initial.append(value) or {})
        session = self.create(channel, protocol=protocol)
        submitted = await session.submit(request_id="canonical-A", content="input")
        self.assertEqual(await submitted.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual((protocol.calls, len(projected), initial), (1, 2, ["input"]))
        versions = session._journal.versions("workflow")
        self.assertEqual(len(versions), 3)
        self.assertNotIn("inputRef", versions[0][1])
        [(request_key, request)] = [
            (key, value) for key, value in session._journal.records.items()
            if key.startswith("request:")]
        reference = request_key[len("request:"):]
        for _, value in versions[1:]:
            self.assertEqual(value["inputRef"], "canonical-A")
            self.assertEqual(value["requests"]["direct"],
                             {"status": "completed", "text": "cached",
                              "responseRef": reference})
        cache_seq = versions[1][0]
        batch = next(item for item in self.batches(session) if item["seq"] == cache_seq)
        values = {item["id"]: item["value"] for item in batch["changes"]}
        self.assertTrue(any(key.startswith("attempt:") and value["status"] == "succeeded"
                            for key, value in values.items()))
        self.assertTrue(any(key.startswith("request:") and "result" in value
                            for key, value in values.items()))
        self.assertIn(request_key, values)
        self.assertEqual(
            (request["owner"], [value["responseRef"]
             for key, value in values.items()
             if key.startswith("attempt:") and value["status"] == "succeeded"]),
            ({"submissionId": "canonical-A"}, [reference]))
        self.assertEqual(values["workflow"]["requests"]["direct"],
                         {"status": "completed", "responseRef": reference})
        self.assertEqual(projected[1]["inputRef"], "canonical-A")
        self.assertEqual(session.find_input("canonical-A")["progress"]["details"],
                         {"saved": {"1": "phase"}})
        expected = copy.deepcopy(session._workflow)
        before = session._journal.path.read_bytes()
        await self.servers[-1].close()
        cold = self.create(channel, protocol=protocol, session_id=session.session_id)
        self.assertEqual(cold._workflow, expected)
        self.assertEqual(cold._journal.path.read_bytes(), before)
        self.assertEqual((protocol.calls, len(projected), len(advances)), (1, 2, 2))

    async def test_legacy_cold_and_cache_hit_do_not_backfill_new_cache_uses_captured_input(self):
        channel = self.channel("workflow", lambda _value, _ctx: None)
        protocol = ScriptProtocol([text_result("new")])
        session = self.create(channel, protocol=protocol)
        submission = await session.submit(request_id="captured", content="input")
        legacy = checkpoint.with_request(session._workflow, "old", "legacy")
        session._append([{"id": "workflow", "value": legacy}])
        session._apply_batch([{"id": "workflow", "value": legacy}])
        await self.servers[-1].close()
        cold = self.create(channel, protocol=protocol, session_id=session.session_id)
        before = self.snapshot(cold)
        self.assertNotIn("inputRef", cold._workflow)
        record = cold._inputs["captured"]
        ctx = WorkflowContext(cold, submission, record)
        self.assertEqual(await ctx.request("old", "probe"), "legacy")
        self.assertEqual(self.snapshot(cold), before)
        self.assertEqual(await ctx.request("new", "probe"), "new")
        self.assertEqual(cold._workflow["inputRef"], "captured")
        self.assertEqual(cold._workflow["requests"]["old"]["text"], "legacy")
        ctx._revoke()

    async def test_loop_rounds_start_empty_and_stamp_their_own_captured_input(self):
        starts, owners = [], []
        protocol = ScriptProtocol([text_result("one"), text_result("two")])
        session = None

        async def advance(value, ctx):
            starts.append(copy.deepcopy(value))
            result = await ctx.request("same", "probe")
            owners.append((ctx._record["requestId"], session._workflow["inputRef"]))
            ctx.finish(result)

        session = self.create(self.channel("loop", advance), protocol=protocol)
        first = await session.submit(request_id="external", content="input")
        self.assertEqual((await first.wait())["output"], "one")
        self.clock.at("2026-01-01T11:00:00+00:00")
        known = set(session._submissions)
        self.assertEqual(self.clock.fire_due(), 1)
        await asyncio.sleep(0)
        second = next(value for key, value in session._submissions.items() if key not in known)
        self.assertEqual((await second.wait())["output"], "two")
        self.assertEqual(protocol.calls, 2)
        for value in starts:
            self.assertNotIn("inputRef", value)
            self.assertEqual(value["requests"], {})
        self.assertEqual([left for left, _ in owners], [right for _, right in owners])
        self.assertNotEqual(owners[0][0], owners[1][0])

    async def test_fixed_old_head_and_nested_continuation_rebind_only_metadata(self):
        callbacks, parsed = [], []
        protocol = ScriptProtocol([text_result("old"), text_result("later")])
        session = None

        async def advance(value, ctx):
            if not value["saved"]:
                await ctx.request("old", "probe")
                ctx.save("selected")
            elif ctx._record["requestId"] == "A":
                await ctx.request("later", "probe")
                ctx.save("later")
                ctx.finish("done")
            else:
                self.assertEqual(await ctx.request("old", "probe"), "old")
                ctx.save(ctx._record["requestId"])
                ctx.finish("continued")

        channel = self.channel("workflow", advance,
                               initial=lambda value: parsed.append(value) or {},
                               progress=lambda value: callbacks.append(value) or {"business": len(value["saved"])})
        session = self.create(channel, protocol=protocol)
        first = await session.submit(request_id="A", content="input")
        await first.wait()
        point = next(value for value in session.safe_points()["items"]
                     if value["kind"] == "workflow-checkpoint")
        latest = copy.deepcopy(session._workflow)
        branch = self.fork(session, point, "fork-B")
        selected = history.snapshot(session, branch["branchId"], branch["head"]).records["workflow"]
        self.assertIn("later", latest["requests"])
        self.assertNotIn("later", selected["requests"])
        before_callbacks = len(callbacks)
        continued = await session.continue_workflow(request_id="B", branch_id=branch["branchId"])
        staged = copy.deepcopy(session._workflow)
        self.assertEqual(len(callbacks), before_callbacks)
        self.assertEqual({key: value for key, value in staged.items()
                          if key not in ("scope", "inputRef")},
                         {key: value for key, value in selected.items()
                          if key not in ("scope", "inputRef")})
        self.assertEqual((selected["inputRef"], staged["inputRef"]), ("A", "B"))
        before = self.snapshot(session)
        self.assertIs(await session.continue_workflow(request_id="B", branch_id=[]), continued)
        self.assertEqual(self.snapshot(session), before)
        await continued.wait()
        b_point = [value for value in session.safe_points()["items"]
                   if value["kind"] == "workflow-checkpoint"][-1]
        nested_branch = self.fork(session, b_point, "fork-C")
        nested = await session.continue_workflow(request_id="C", branch_id=nested_branch["branchId"])
        self.assertEqual(session._workflow["inputRef"], "C")
        self.assertEqual(session._inputs["C"]["continuation"]["requestId"], "B")
        self.assertEqual(session._workflow["requests"], selected["requests"])
        await nested.wait()
        self.assertEqual(protocol.calls, 2)
        self.assertEqual(parsed, ["input"])
        self.assertEqual(len(callbacks), 5)  # initial + A's two saves + B/C saves
        self.assertEqual(session.find_input("C")["progress"]["details"], {"business": 3})

    async def test_legacy_continuation_preserves_missing_owner(self):
        def advance(value, ctx):
            if not value["saved"]:
                ctx.save("legacy")
            else:
                ctx.finish("done")
        session = self.create(self.channel("workflow", advance))
        submitted = await session.submit(request_id="A", content="input")
        await submitted.wait()
        point = next(value for value in session.safe_points()["items"]
                     if value["kind"] == "workflow-checkpoint")
        branch = self.fork(session, point, "legacy")
        continued = await session.continue_workflow(request_id="B", branch_id=branch["branchId"])
        self.assertNotIn("inputRef", session._workflow)
        await continued.wait()
        self.assertNotIn("inputRef", session._workflow)

    async def test_continuation_denial_reentry_and_rejected_append_leave_no_ghost_owner(self):
        async def advance(value, ctx):
            if not value["saved"]:
                await ctx.request("old", "probe")
                ctx.save("phase")
            else:
                ctx.finish("done")
        session = self.create(self.channel("workflow", advance),
                              protocol=ScriptProtocol([text_result("old")]))
        first = await session.submit(request_id="A", content="input")
        await first.wait()
        point = next(value for value in session.safe_points()["items"]
                     if value["kind"] == "workflow-checkpoint")
        branch = self.fork(session, point, "reject")
        for decision, code in ((False, "forbidden"), (None, "authorization-unavailable")):
            session.authorize = lambda access: decision if access["action"] == "read" else True
            before = self.snapshot(session)
            with self.assertRaises(ServiceError) as raised:
                await session.continue_workflow(request_id="denied", branch_id=branch["branchId"])
            self.assertEqual(raised.exception.code, code)
            self.assertEqual(self.snapshot(session), before)
        session.authorize = lambda _: True
        before = self.snapshot(session)
        with patch.object(session._journal, "append", side_effect=OSError("refused")):
            with self.assertRaises(OSError):
                await session.continue_workflow(request_id="refused", branch_id=branch["branchId"])
        self.assertEqual(self.snapshot(session), before)
        entered = []
        def reenter(access):
            if access["action"] == "read" and not entered:
                entered.append(True)
                self.fork(session, point, "reentered")
            return True
        session.authorize = reenter
        with self.assertRaises(ServiceError) as raised:
            await session.continue_workflow(request_id="stale", branch_id=branch["branchId"])
        self.assertEqual(raised.exception.code, "stale-branch")
        self.assertNotIn("input:stale", session._journal.records)
        self.assertEqual(session._workflow["inputRef"], "A")

    async def test_late_direct_result_after_stop_close_or_invocation_revoke_has_no_owner(self):
        for cause in ("cancel", "close", "revoke"):
            with self.subTest(cause=cause):
                entered, release, returned = (asyncio.Event() for _ in range(3))
                contexts = []

                class LateProtocol(ScriptProtocol):
                    async def _stream(self):
                        entered.set()
                        while not release.is_set():
                            try:
                                await release.wait()
                            except asyncio.CancelledError:
                                pass
                        returned.set()
                        yield text_result("late")

                async def advance(_value, ctx):
                    contexts.append(ctx)
                    await ctx.request("late", "probe")
                    ctx.finish("late")

                session = self.create(self.channel("workflow", advance),
                                      protocol=LateProtocol([]))
                submitted = await session.submit(request_id="A", content="input")
                await asyncio.wait_for(entered.wait(), 1)
                stopping = None
                if cause == "cancel":
                    stopping = asyncio.create_task(session.cancel())
                elif cause == "close":
                    stopping = asyncio.create_task(session.close())
                else:
                    contexts[0]._revoke()
                if stopping is not None:
                    await asyncio.sleep(0)
                release.set()
                if stopping is not None:
                    await asyncio.wait_for(stopping, 2)
                await asyncio.wait_for(returned.wait(), 1)
                await submitted._join(1)
                self.assertEqual(session._workflow["requests"], {})
                self.assertTrue(all("inputRef" not in value
                                    for _, value in session._journal.versions("workflow")))

    async def test_failed_sample_and_refused_success_batch_do_not_stamp(self):
        for mode in ("length", "append"):
            with self.subTest(mode=mode):
                checked = []
                session = None
                event = text_result("text")
                if mode == "length":
                    event["stop"] = "length"

                async def advance(_value, ctx):
                    before = copy.deepcopy(session._workflow)
                    if mode == "append":
                        append = session._journal.append
                        def reject_cache(changes):
                            if any(item["id"] == "workflow" for item in changes):
                                raise OSError("refused")
                            return append(changes)
                        with patch.object(session._journal, "append", side_effect=reject_cache):
                            with self.assertRaises(OSError):
                                await ctx.request("direct", "probe")
                    else:
                        with self.assertRaises(ServiceError):
                            await ctx.request("direct", "probe")
                    self.assertEqual(session._workflow, before)
                    self.assertNotIn("inputRef", session._workflow)
                    checked.append(True)
                    ctx.finish("done")

                session = self.create(self.channel("workflow", advance),
                                      protocol=ScriptProtocol([event]))
                submitted = await session.submit(request_id="A", content="input")
                await submitted.wait()
                self.assertEqual(checked, [True])
                self.assertTrue(all("inputRef" not in value
                                    for _, value in session._journal.versions("workflow")))
