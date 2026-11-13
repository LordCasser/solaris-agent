"""Actual direct producers reuse canonical response bodies in stable caches."""

import asyncio
import copy
import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_loop_channel, define_workflow_channel)
from solaris_agent.records import checkpoint
from solaris_agent.storage import journal as journal_module
from solaris_agent.storage import response
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER
from .test_loop import FakeClock
from .test_workflow import ScriptProtocol, tool_result


def result(text="汉🙂tail", **extra):
    return {"type": "result", "text": text, "stop": "stop", "blocks": [
        {"type": "reasoning", "text": "先想🙂"},
        {"type": "text", "text": text[:2]},
        {"type": "reasoning", "text": "再想"},
        {"type": "text", "text": text[2:]},
    ], **extra}


class Protocol(ScriptProtocol):
    def __init__(self, results, before_result=None):
        super().__init__(results)
        self.before_result = before_result

    async def _stream(self):
        yield {"type": "usage", "usage": {"input": 7, "output": 2},
               "finalFields": ["input", "output"]}
        if self.before_result is not None:
            self.before_result()
        yield self._results.pop(0)


class ResponseCacheProducerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-cache-producer-")
        self.servers = []
        self.previous_clock = time_util.clock()
        self.clock = FakeClock()
        time_util.use_clock(self.clock)

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        time_util.use_clock(self.previous_clock)
        self.temp.cleanup()

    def channel(self, advance, kind="workflow", **options):
        define = (define_loop_channel if kind == "loop"
                  else define_workflow_channel)
        if kind == "loop":
            options["interval_ms"] = 3600000
        return define(
            name="flow", version="1", initial=lambda _: {}, advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Answer."}}}, **options)

    def create(self, channel, protocol, *, directory=None, session_id=None):
        directory = directory or Path(self.temp.name) / str(uuid4())
        server = create_agent_server(
            data_dir=directory, channels=[channel], providers=[PROVIDER],
            protocol=protocol, authorize=lambda _: True,
            resolve_credential=lambda *_: "secret")
        self.servers.append(server)
        return server.create_session(channel=channel.name, principal=PRINCIPAL,
                                     session_id=session_id or str(uuid4()))

    def rows(self, session):
        return [json.loads(line) for line in
                session._journal.path.read_bytes().splitlines()]

    def state(self, session):
        return (session._journal.seq, session._journal.path.read_bytes(),
                copy.deepcopy(session._journal.records.get("current")),
                copy.deepcopy(session._workflow))

    def fork(self, session, point, operation):
        return session.rewind(
            operation_id=operation, point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))["branch"]

    def assert_cache(self, session, key, event, owner, kind="workflow", *,
                     metadata=None):
        entry = session._workflow["requests"][key]
        ref = entry["responseRef"]
        expected = {"status": "completed", "text": event["text"],
                    "responseRef": ref}
        if metadata is not None:
            expected["metadata"] = metadata
        self.assertEqual(entry, expected)
        # Public activity is the source of the public response handle.
        [activity] = [item for item in session.activity()["requests"]
                      if item["requestRef"] == ref]
        self.assertEqual(activity["purpose"], "answer")
        self.assertEqual(activity["origin"],
                         "loop-round" if kind == "loop" else "investigation")
        self.assertIsNone(activity["conversationId"])
        delivered = session.response(activity["requestRef"])
        self.assertEqual({k: delivered[k] for k in ("text", "blocks", "stop")},
                         {k: event[k] for k in ("text", "blocks", "stop")})
        request = session._journal.records["request:" + ref]
        self.assertEqual(request["owner"], {"submissionId": owner})
        self.assertEqual(session._workflow["inputRef"], owner)
        [(seq, _)] = [(seq, value) for seq, value in
                      session._journal.versions("request:" + ref)
                      if "result" in value]
        physical = next(row for row in self.rows(session) if row["seq"] == seq)
        changes = {c["id"]: c["value"] for c in physical["changes"]}
        self.assertEqual(changes["attempt:" + ref + ":1"]["status"], "succeeded")
        self.assertEqual(changes["attempt:" + ref + ":1"]["responseRef"], ref)
        committed = session._journal.snapshot(until_seq=seq)["workflow"]
        self.assertEqual(changes["workflow"]["requests"][key],
                         {k: v for k, v in committed["requests"][key].items()
                          if k != "text"})
        self.assertIn((seq, committed), session._journal.versions("workflow"))
        return ref

    async def test_workflow_and_loop_actual_ref_atomic_blocks_and_cold_cache_hit(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                event = result(responseRef="forged-protocol-ref")
                cold_dir = Path(self.temp.name) / ("cold-" + kind)
                copied = []
                session = None

                async def advance(_value, ctx):
                    before = self.state(ctx._session)
                    text = await ctx.request("stable", "probe", "host material")
                    self.assertIs(type(text), str)
                    self.assertEqual(text, event["text"])
                    after = self.state(ctx._session)
                    self.assertEqual(await ctx.request("stable", "probe"), text)
                    self.assertEqual(self.state(ctx._session), after)
                    if copied:
                        self.assertEqual(after, before)  # cold hit: zero append
                    else:
                        # Preserve an actual accepted/cache commit crash prefix.
                        target = cold_dir / "flow" / session._journal.path.name
                        target.parent.mkdir(parents=True)
                        shutil.copy2(session._journal.path, target)
                        copied.append(True)
                    ctx.finish("done")

                channel = self.channel(advance, kind)
                protocol = Protocol([event])
                session = self.create(channel, protocol)
                submitted = await session.submit(request_id="A", content="input")
                self.assertEqual(await submitted.wait(),
                                 {"status": "completed", "output": "done"})
                ref = self.assert_cache(session, "stable", event, "A", kind)
                self.assertNotEqual(ref, event["responseRef"])
                self.assertEqual(protocol.calls, 1)
                self.assertNotIn("tools", protocol.requests[0]["payload"])
                cold_protocol = Protocol([])
                cold = self.create(channel, cold_protocol, directory=cold_dir,
                                   session_id=session.session_id)
                self.assertTrue(cold.recover())
                replay = await cold.submit(request_id="A", content="ignored")
                self.assertEqual(await replay.wait(),
                                 {"status": "completed", "output": "done"})
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(cold._workflow["requests"],
                                 session._workflow["requests"])

    async def test_loop_new_rounds_bind_their_own_input_and_actual_response(self):
        starts, owners = [], []
        session = None
        events = [result("one"), result("two")]

        async def advance(value, ctx):
            starts.append(value)
            text = await ctx.request("same", "probe")
            owners.append((ctx._record["requestId"],
                           session._workflow["requests"]["same"]["responseRef"]))
            ctx.finish(text)

        protocol = Protocol(events.copy())
        session = self.create(self.channel(advance, "loop"), protocol)
        first = await session.submit(request_id="external", content="input")
        self.assertEqual((await first.wait())["output"], "one")
        self.assert_cache(session, "same", events[0], "external", "loop")
        self.clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(self.clock.fire_due(), 1)
        await asyncio.sleep(0)
        second = next(item for key, item in session._submissions.items()
                      if key != "external")
        self.assertEqual((await second.wait())["output"], "two")
        self.assert_cache(session, "same", events[1], owners[1][0], "loop")
        self.assertEqual(protocol.calls, 2)
        self.assertNotEqual(owners[0][0], owners[1][0])
        self.assertNotEqual(owners[0][1], owners[1][1])
        for value in starts:
            self.assertEqual(value["requests"], {})
            self.assertNotIn("inputRef", value)

    async def test_large_unicode_old_head_nested_continuation_single_body_and_no_io(self):
        text = '汉🙂"\\\n' * 30000
        self.assertGreaterEqual(len(text.encode()), 300000)
        event = result(text)
        protocol = Protocol([event, result("after-head"), result("B-owned")])
        session = None
        hits = []
        metadata = {"flag": False, "ordered": [1, {"empty": []}]}

        async def advance(value, ctx):
            if not value["saved"]:
                self.assertIs(type(await ctx.request("old", "probe")), str)
                # Add opaque metadata to the actual producer's completed entry.
                revised = copy.deepcopy(session._workflow)
                revised["requests"]["old"]["metadata"] = metadata
                batch = [{"id": "workflow", "value": revised}]
                session._append(batch)
                session._apply_batch(batch)
                ctx.save("A3")
            elif ctx._record["requestId"] == "A":
                await ctx.request("later", "probe")
                ctx.save("A4")
                ctx.finish("A")
            else:
                before = self.state(session)
                hits.append(await ctx.request("old", "probe", "different material"))
                self.assertEqual(self.state(session), before)
                self.assertNotIn("later", value["requests"])
                if ctx._record["requestId"] == "B":
                    await ctx.request("branch-own", "probe")
                ctx.save(ctx._record["requestId"])
                ctx.finish("continued")

        channel = self.channel(advance)
        session = self.create(channel, protocol)
        await (await session.submit(request_id="A", content="input")).wait()
        ref = session._workflow["requests"]["old"]["responseRef"]
        self.assert_cache(session, "old", event, "A", metadata=metadata)
        points = [p for p in session.safe_points()["items"]
                  if p["kind"] == "workflow-checkpoint"]
        branch = self.fork(session, points[0], "B-from-A3")
        b = await session.continue_workflow(request_id="B", branch_id=branch["branchId"])
        selected = copy.deepcopy(session._workflow["requests"])
        self.assertEqual(session._workflow["inputRef"], "B")
        self.assertEqual(set(selected), {"old"})
        self.assertEqual(selected["old"]["responseRef"], ref)
        self.assertEqual(selected["old"]["metadata"], metadata)
        await b.wait()
        selected = copy.deepcopy(session._workflow["requests"])
        self.assertEqual(set(selected), {"old", "branch-own"})
        b_ref = selected["branch-own"]["responseRef"]
        self.assertEqual(session._journal.records["request:" + b_ref]["owner"],
                         {"submissionId": "B"})
        b_point = [p for p in session.safe_points()["items"]
                   if p["kind"] == "workflow-checkpoint"][-1]
        branch = self.fork(session, b_point, "C-from-B")
        c = await session.continue_workflow(request_id="C", branch_id=branch["branchId"])
        self.assertEqual(session._workflow["inputRef"], "C")
        self.assertEqual(session._inputs["C"]["continuation"]["requestId"], "B")
        await c.wait()
        self.assertEqual(session._workflow["requests"], selected)
        self.assertEqual(hits, [text, text])
        self.assertEqual(protocol.calls, 3)  # A's old/later and B's new key
        self.assertEqual(session._journal.records["request:" + ref]["owner"],
                         {"submissionId": "A"})
        bodies = list(session._journal.path.with_suffix(".artifacts").glob("*.json"))
        self.assertEqual(len(bodies), 1)
        [body] = bodies
        self.assertEqual(body.stem, hashlib.sha256(body.read_bytes()).hexdigest())
        self.assertEqual(json.loads(body.read_bytes()), {"blocks": event["blocks"]})
        for line in session._journal.path.read_bytes().splitlines(keepends=True):
            self.assertLess(len(line), journal_module.MAX_RECORD_BYTES)
        for row in self.rows(session):
            for change in row["changes"]:
                if change["id"] == "workflow":
                    for entry in change["value"]["requests"].values():
                        self.assertNotIn("text", entry)
        expected, versions = session._journal.snapshot(), session._journal.versions("workflow")
        await self.servers[-1].close()
        cold_protocol = Protocol([])
        cold = self.create(channel, cold_protocol,
                           directory=session._journal.path.parent.parent,
                           session_id=session.session_id)
        before = self.state(cold)
        with mock.patch.object(response, "_read_body", side_effect=AssertionError("query body IO")), \
                mock.patch.object(response, "_write_body", side_effect=AssertionError("query body IO")):
            self.assertEqual(cold._journal.snapshot(), expected)
            self.assertEqual(cold._journal.versions("workflow"), versions)
            [activity] = [item for item in cold.activity()["requests"]
                          if item["requestRef"] == ref]
            self.assertEqual(cold.response(activity["requestRef"])["blocks"], event["blocks"])
            self.assertEqual(self.state(cold), before)
        self.assertEqual(cold_protocol.calls, 0)

    async def test_business_length_tools_and_no_tool_condition_never_cache(self):
        for event, code in (
                (result("short", stop="length"), "truncated-output"),
                (tool_result(("fetch", "{}")), "unexpected-tool-call"),
                (result(toolCalls=tool_result(("fetch", "{}"))["toolCalls"]),
                 "unexpected-tool-call")):
            with self.subTest(code=code, stop=event["stop"]):
                async def advance(_value, ctx):
                    await ctx.request("bad", "probe")
                protocol = Protocol([event])
                session = self.create(self.channel(advance), protocol)
                submitted = await session.submit(request_id="A", content="input")
                self.assertEqual(await submitted.wait(), {"status": "failed", "code": code})
                self.assertEqual(session._workflow["requests"], {})
                self.assertNotIn("inputRef", session._workflow)
                [attempt] = [value for key, value in session._journal.records.items()
                             if key.startswith("attempt:")]
                self.assertEqual(attempt["status"], "succeeded")
                [activity] = session.activity()["requests"]
                self.assertEqual(session.response(activity["requestRef"])["text"], event["text"])
                self.assertEqual(protocol.calls, 1)

    async def test_late_cancel_close_and_revoked_invocation_never_cache_ref(self):
        for cause in ("cancel", "close", "revoke"):
            with self.subTest(cause=cause):
                entered, release, returned = (asyncio.Event() for _ in range(3))
                contexts = []

                class Late(Protocol):
                    async def _stream(self):
                        entered.set()
                        while not release.is_set():
                            try:
                                await release.wait()
                            except asyncio.CancelledError:
                                pass
                        returned.set()
                        yield result()

                async def advance(_value, ctx):
                    contexts.append(ctx)
                    await ctx.request("late", "probe")

                session = self.create(self.channel(advance), Late([]))
                submitted = await session.submit(request_id="A", content="input")
                await asyncio.wait_for(entered.wait(), 1)
                stopping = None
                if cause == "cancel":
                    stopping = asyncio.create_task(session.cancel())
                elif cause == "close":
                    stopping = asyncio.create_task(session.close())
                else:
                    contexts[0]._revoke()
                await asyncio.sleep(0)
                release.set()
                if stopping is not None:
                    await asyncio.wait_for(stopping, 2)
                await asyncio.wait_for(returned.wait(), 1)
                await submitted._join(1)
                for _, value in session._journal.versions("workflow"):
                    self.assertEqual(value["requests"], {})
                    self.assertNotIn("inputRef", value)
                self.assertFalse(any("result" in value for key, value in
                                     session._journal.records.items() if key.startswith("request:")))
                self.assertFalse(any("responseRef" in value for key, value in
                                     session._journal.records.items() if key.startswith("attempt:")))

    async def test_body_write_failure_and_real_journal_cap_leave_no_ghost_cache(self):
        for mode in ("body", "cap"):
            with self.subTest(mode=mode):
                session = None
                before, failed_candidates, errors = [], [], []
                patcher = None
                protocol = Protocol([result("汉🙂" * 50000)])

                def arm():
                    nonlocal patcher
                    before.append(self.state(session))
                    if mode == "cap":
                        patcher = mock.patch.object(journal_module, "MAX_RECORD_BYTES", 128)
                    else:
                        patcher = mock.patch.object(response, "_write_body",
                            side_effect=ServiceError("storage-failed", 503))
                    patcher.start()

                async def advance(_value, ctx):
                    append = session._journal.append
                    def capture(changes):
                        for change in changes:
                            if change["id"].startswith("attempt:"):
                                failed_candidates.append(copy.deepcopy(change["value"]))
                        return append(changes)
                    try:
                        with mock.patch.object(session._journal, "append", side_effect=capture):
                            await ctx.request("failed", "probe")
                    except ServiceError as error:
                        errors.append(error.code)
                    finally:
                        if patcher is not None:
                            patcher.stop()
                    self.assertEqual(session._workflow, before[0][3])
                    self.assertNotIn("inputRef", session._workflow)
                    [activity] = session.activity()["requests"]
                    self.assertNotIn("result", session._journal.records["request:" + activity["requestRef"]])
                    [attempt] = [value for key, value in session._journal.records.items()
                                 if key.startswith("attempt:")]
                    self.assertNotIn("responseRef", attempt)
                    self.assertFalse(session._journal._faulted)
                    if mode == "cap":
                        self.assertEqual(self.state(session), before[0])
                        self.assertEqual(attempt["status"], "pending")
                    else:
                        self.assertEqual(session._journal.seq, before[0][0] + 1)
                        self.assertEqual(attempt["status"], "failed")
                        self.assertEqual(attempt["error"], {"code": "storage-failed"})
                        self.assertEqual(attempt["usage"], {"input": 7, "output": 2})
                        candidate = next(v for v in failed_candidates if v["status"] == "succeeded")
                        self.assertEqual(attempt["finishedAt"], candidate["finishedAt"])
                        self.assertEqual(attempt["startedAt"], candidate["startedAt"])
                    ctx.finish("checked")

                protocol.before_result = arm
                session = self.create(self.channel(advance), protocol)
                submitted = await session.submit(request_id="A", content="input")
                self.assertEqual(await submitted.wait(),
                                 {"status": "completed", "output": "checked"})
                self.assertEqual(errors, ["storage-failed" if mode == "body" else "record-too-large"])
                self.assertEqual(protocol.calls, 1)

    async def test_success_clock_save_reentry_and_parallel_keys_keep_latest(self):
        session = None
        projected, clock_entries = [], []
        protocol = Protocol([result("first"), result("second")])

        async def advance(value, ctx):
            if value["saved"]:
                ctx.finish("done")
                return
            def finished_now():
                clock_entries.append(True)
                ctx.save("clock phase")
                return time_util.now()
            with mock.patch("solaris_agent.core.model.attempt.now", side_effect=finished_now):
                first = await ctx.request("first", "probe")
            self.assertEqual(first, "first")
            self.assertEqual(session._workflow["saved"], {"1": "clock phase", "2": "clock phase"})
            self.assertEqual(session._workflow["requests"]["first"]["text"], "first")
            await ctx.request("second", "probe")
            self.assertEqual(set(session._workflow["requests"]), {"first", "second"})
            ctx.finish("done")

        channel = self.channel(advance, progress=lambda value: projected.append(value) or None)
        session = self.create(channel, protocol)
        submitted = await session.submit(request_id="A", content="input")
        self.assertEqual((await submitted.wait())["status"], "completed")
        self.assertEqual(len(clock_entries), 2)  # pending and succeeded stamps
        self.assertEqual(len(projected), 3)  # initial plus the two explicit saves
        self.assert_cache(session, "first", result("first"), "A")
        self.assert_cache(session, "second", result("second"), "A")

        entered = [asyncio.Event(), asyncio.Event()]
        release = [asyncio.Event(), asyncio.Event()]
        class Concurrent(Protocol):
            def stream(self, request):
                index = self.calls
                self.calls += 1
                async def events():
                    entered[index].set()
                    await release[index].wait()
                    yield result("same text")
                return events()

        async def parallel(_value, ctx):
            values = await asyncio.gather(ctx.request("left", "probe"),
                                          ctx.request("right", "probe"))
            ctx.finish(values)

        protocol = Concurrent([])
        session = self.create(self.channel(parallel), protocol)
        submitted = await session.submit(request_id="parallel", content="input")
        await asyncio.wait_for(asyncio.gather(*(e.wait() for e in entered)), 1)
        release[1].set()
        await asyncio.sleep(0)
        release[0].set()
        self.assertEqual((await submitted.wait())["output"], ["same text", "same text"])
        refs = [self.assert_cache(session, key, result("same text"), "parallel")
                for key in ("left", "right")]
        self.assertNotEqual(*refs)

    async def test_legacy_cache_is_not_backfilled_and_original_model_read_is_current(self):
        legacy = checkpoint.with_request(checkpoint.initial_record({}), "old", "legacy")
        self.assertEqual(legacy["requests"]["old"], {"status": "completed", "text": "legacy"})
        self.assertEqual(checkpoint.with_request(
            checkpoint.initial_record({}), "old", "legacy", response_ref=None), legacy)
        for invalid in ("", False, 0, [], {}):
            with self.subTest(invalid=invalid):
                with self.assertRaises(ServiceError) as raised:
                    checkpoint.with_request(legacy, "new", "text", response_ref=invalid)
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 ("corrupt-session", 503))
        session = None
        reads = []

        async def advance(_value, ctx):
            # A legacy no-ref entry is preserved while the real producer adds its own.
            session._append([{"id": "workflow", "value": legacy}])
            session._apply_batch([{"id": "workflow", "value": legacy}])
            before = self.state(session)
            self.assertEqual(await ctx.request("old", "probe"), "legacy")
            self.assertEqual(self.state(session), before)
            await ctx.request("new", "probe", "host-only input")
            self.assertEqual(session._workflow["requests"]["old"], legacy["requests"]["old"])
            ctx.finish("done")

        session = self.create(self.channel(advance), Protocol([result()]))
        await (await session.submit(request_id="A", content="input")).wait()
        ref = self.assert_cache(session, "new", result(), "A")
        before = self.state(session)
        for decision, code in ((False, "forbidden"), (None, "authorization-unavailable"), (True, None)):
            reads.clear()
            def authorize(access):
                reads.append(copy.deepcopy(access))
                return decision if "model" in access else True
            session.authorize = authorize
            if code:
                with self.assertRaises(ServiceError) as raised:
                    session.response(ref)
                self.assertEqual(raised.exception.code, code)
            else:
                self.assertEqual(session.response(ref)["blocks"], result()["blocks"])
            self.assertTrue(any(a.get("model") == "prov/text" for a in reads))
            self.assertTrue(all(a["sources"] == [] and "tool" not in a for a in reads))
            self.assertEqual(self.state(session), before)
