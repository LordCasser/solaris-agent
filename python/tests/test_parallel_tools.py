"""S6 public-entry checks for fixed-size ordinary tool groups."""

import asyncio
import json
import tempfile
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_loop_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.storage import journal as journal_module
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, observe_child)
from .test_loop import FakeClock
from .test_tools import ScriptProtocol, text_result, tool_result


# 长于测试自己的 wait_for。只有已采样的期限走注入时钟。
_CLOCK_DELAY_FLOOR = 30


class _Armed:
    """One long loop timer. ``advance`` fires it; ``cancel`` drops it."""

    def __init__(self, at, callback, args, context):
        self.at = at
        self.callback = callback
        self.args = args
        self.context = context
        self.cancelled = False
        self._queued = False
        # ``BaseEventLoop.call_later`` reads this on every handle.
        self._source_traceback = None

    def cancel(self):
        self.cancelled = True

    def queue(self):
        if self.cancelled or self._queued:
            return
        self._queued = True
        asyncio.get_running_loop().call_soon(self._run, context=self.context)

    def _run(self):
        if self.cancelled:
            return
        self.cancelled = True
        self.callback(*self.args)


class DeadlineClock:
    """Injectable clock whose ``advance`` expires an already armed wait.

    Group and model waits sample ``seconds_until`` once into the running
    loop (``asyncio.wait`` / ``wait_for``). Moving ``current`` alone does
    not release that timer. Delays of at least 30s stay here so a test can
    enter the real wait, then expire it. Shorter delays stay on the loop.
    """

    def __init__(self, start="2026-01-01T10:00:00+00:00"):
        self.current = datetime.fromisoformat(start)
        self._armed = []

    def now(self):
        return self.current

    def call_later(self, seconds, callback):
        loop = asyncio.get_running_loop()
        return loop.call_later(max(0.0, seconds), callback)

    def advance(self, milliseconds):
        self.current += timedelta(milliseconds=milliseconds)
        due = [item for item in self._armed
               if not item.cancelled and item.at <= self.current]
        for item in due:
            item.queue()


@contextmanager
def bind_deadline_clock(clock):
    """Hold loop delays of at least 30s on ``clock`` for this block."""
    loop = asyncio.get_running_loop()
    original = loop.call_at

    def call_at(when, callback, *args, context=None):
        delay = when - loop.time()
        if delay < _CLOCK_DELAY_FLOOR:
            return original(when, callback, *args, context=context)
        handle = _Armed(
            clock.current + timedelta(seconds=delay),
            callback, args, context)
        clock._armed.append(handle)
        return handle

    loop.call_at = call_at
    try:
        yield
    finally:
        loop.call_at = original


INDEX_SCHEMA = {"type": "object", "properties": {"index": {"type": "integer"}},
                "required": ["index"]}
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}


def ordinary_calls(count):
    return tool_result(*[("work", json.dumps({"index": index}))
                         for index in range(count)])


class HeldTools:
    """Independent external waits, each released explicitly by its test."""

    def __init__(self, count):
        self.started = [asyncio.Event() for _ in range(count)]
        self.release = [asyncio.Event() for _ in range(count)]
        self.finished = [asyncio.Event() for _ in range(count)]
        self.cancelled = [asyncio.Event() for _ in range(count)]
        self.swallow_cancel = False
        self.tasks = []
        self.result = lambda index: {"index": index}
        self.order = []
        self.active = 0
        self.peak = 0
        self.on_start = None

    async def execute(self, context):
        index = context["arguments"]["index"]
        self.order.append(index)
        self.active += 1
        self.peak = max(self.peak, self.active)
        self.started[index].set()
        self.tasks.append(asyncio.current_task())
        try:
            if self.on_start is not None:
                self.on_start(index)
            try:
                await self.release[index].wait()
            except asyncio.CancelledError:
                self.cancelled[index].set()
                if not self.swallow_cancel:
                    raise
                await self.release[index].wait()
            return self.result(index)
        finally:
            self.active -= 1
            self.finished[index].set()


class ParallelToolTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-parallel-tools-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _channel(self, kind, limits, delegation=None):
        if kind == "interactive":
            return define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions=PARENT_MARKER, tools=["work"], limits=limits,
                delegation=delegation)

        async def advance(_state, context):
            context.finish(await context.investigate("probe", "probe", "work"))

        options = dict(
            name="flow" if kind == "workflow" else "tick", version="1",
            limits=limits, execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe.",
                "tools": ["work"], "end": END_SCHEMA}}},
            initial=lambda content: content, advance=advance)
        if kind == "loop":
            return define_loop_channel(interval_ms=3_600_000, **options)
        return define_workflow_channel(**options)

    def _open(self, protocol, channel, tool, authorize=None, session_id=None):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _reference: "secret",
            protocol=protocol, registered_tools=[tool])
        return self.server.create_session(
            channel=channel.name, session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def _create(self, protocol, execute, *, kind="workflow", limits=None,
                tool_options=None, authorize=None, delegation=None):
        channel = self._channel(kind, limits, delegation)
        tool = define_tool(name="work", description="Independent work.",
                           parameters=INDEX_SCHEMA, execute=execute,
                           **(tool_options or {}))
        return self._open(protocol, channel, tool, authorize)

    def _rows(self, session):
        path = self.data_dir / session.channel.name / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text().splitlines()]

    def _latest(self, session, prefix):
        return {change["id"]: change["value"]
                for row in self._rows(session) for change in row["changes"]
                if change["id"].startswith(prefix)}

    def _receipts(self, session):
        return [value for value in self._latest(session, "message:").values()
                if value.get("role") == "tool"]

    async def _started(self, held, *indices):
        for index in indices:
            await asyncio.wait_for(held.started[index].wait(), 1)

    async def test_workflow_two_of_five_waits_and_pairs_in_declaration_order(self):
        held = HeldTools(5)
        protocol = ScriptProtocol([
            ordinary_calls(5), tool_result(("end", '{"answer":"done"}'))])
        session = self._create(
            protocol, held.execute, limits={"maxConcurrentTools": 2})
        receipt_counts = []
        held.on_start = lambda index: receipt_counts.append(
            (index, len(self._receipts(session))))
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        self.assertEqual(held.order, [0, 1])
        self.assertEqual(held.peak, 2)
        declaration = next(row for row in self._rows(session)
                           if any(change["value"].get("toolCalls")
                                  for change in row["changes"]
                                  if change["id"].startswith("message:")))
        placeholders = [change["value"] for change in declaration["changes"]
                        if change["id"].startswith("call:")]
        self.assertEqual(len(placeholders), 5)
        self.assertTrue(all(call["status"] == "running" and
                            call["dispatchStarted"] is False
                            for call in placeholders))
        dispatch_row = next(row for row in self._rows(session)
                            if any(change["value"].get("dispatchStarted") is True
                                   for change in row["changes"]))
        dispatched = [change["value"] for change in dispatch_row["changes"]
                      if change["id"].startswith("call:")]
        self.assertEqual([call["prepared"] for call in dispatched],
                         [{"index": 0}, {"index": 1}])
        held.release[1].set()
        await asyncio.wait_for(held.finished[1].wait(), 1)
        self.assertEqual(held.order, [0, 1])
        self.assertEqual(self._receipts(session), [])
        self.assertEqual(protocol.calls, 1)
        held.release[0].set()
        await self._started(held, 2, 3)
        self.assertEqual([item["callId"] for item in self._receipts(session)],
                         ["call_0", "call_1"])
        held.release[3].set()
        await asyncio.wait_for(held.finished[3].wait(), 1)
        self.assertFalse(held.started[4].is_set())
        held.release[2].set()
        await self._started(held, 4)
        held.release[4].set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "done"}})
        self.assertEqual(held.peak, 2)
        self.assertEqual(receipt_counts, [(0, 0), (1, 0), (2, 2), (3, 2), (4, 4)])
        self.assertEqual([item["callId"] for item in self._receipts(session)[:5]],
                         [f"call_{index}" for index in range(5)])
        self.assertEqual(protocol.calls, 2)
        messages = protocol.requests[1]["payload"]["messages"]
        self.assertEqual([item["callId"] for item in messages
                          if item["role"] == "tool"],
                         [f"call_{index}" for index in range(5)])

    async def test_default_and_explicit_one_keep_serial_dispatch(self):
        for limits in (None, {"maxConcurrentTools": 1}):
            with self.subTest(limits=limits):
                held = HeldTools(2)
                protocol = ScriptProtocol([ordinary_calls(2), text_result("done")])
                session = self._create(protocol, held.execute, kind="interactive",
                                       limits=limits)
                submission = await session.submit(request_id="r1", content="work")
                await self._started(held, 0)
                self.assertFalse(held.started[1].is_set())
                self.assertEqual(len(self._latest(session, "call:")), 1)
                held.release[0].set()
                await self._started(held, 1)
                self.assertEqual(len(self._receipts(session)), 1)
                held.release[1].set()
                self.assertEqual(await submission.wait(),
                                 {"status": "completed", "output": "done"})
                self.assertEqual(held.peak, 1)
                self.assertTrue(all("dispatchStarted" not in call for call in
                                    self._latest(session, "call:").values()))
                await self.server.close()
                self.server = None

    async def _public_pair(self, kind):
        held = HeldTools(2)
        completion = (text_result("done") if kind == "interactive"
                      else tool_result(("end", '{"answer":"done"}')))
        protocol = ScriptProtocol([ordinary_calls(2), completion])
        session = self._create(protocol, held.execute, kind=kind,
                               limits={"maxConcurrentTools": 2})
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        self.assertEqual(held.peak, 2)
        for release in held.release:
            release.set()
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertEqual(protocol.calls, 2)
        self.assertEqual([item["callId"] for item in self._receipts(session)[:2]],
                         ["call_0", "call_1"])

    async def test_interactive_uses_the_same_parallel_consumer(self):
        await self._public_pair("interactive")

    async def test_loop_uses_the_same_parallel_consumer(self):
        await self._public_pair("loop")

    async def test_child_inherits_the_channel_limit(self):
        held = HeldTools(2)
        delegation = {**DELEGATION, "targets": {"probe": {
            **DELEGATION["targets"]["probe"], "tools": ["work"]}}}
        parent = Lane([create_call("child"), observe_child(), text_result("done")])
        child = Lane([ordinary_calls(2),
                      tool_result(("end", '{"answer":"child done"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 2},
                               delegation=delegation)
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        self.assertEqual(held.peak, 2)
        for release in held.release:
            release.set()
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        calls = self._latest(session, "call:").values()
        self.assertEqual([call["status"] for call in calls
                          if call["name"] == "work"], ["succeeded"] * 2)
        self.assertEqual(child.streams, 2)

    async def test_invalid_and_denied_positions_wait_for_earlier_receipt(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        executed = []
        accesses = []

        async def execute(context):
            executed.append(context["arguments"])
            if context["arguments"]["index"] == 10:
                entered.set()
                await release.wait()
            return context["arguments"]

        def authorize(access):
            if access["action"] == "execute" and "tool" in access \
                    and access["tool"]["name"] == "work":
                accesses.append(access)
                return access["tool"]["arguments"]["index"] != 12
            return True

        protocol = ScriptProtocol([tool_result(
            ("work", '{"index":0}'), ("work", '{"index":"invalid"}'),
            ("work", '{"index":2}'), ("unknown", '{}'),
            ("work", '{"index":4}')), text_result("done")])
        session = self._create(
            protocol, execute, kind="interactive", limits={"maxConcurrentTools": 3},
            authorize=authorize, tool_options={"sources": ["notes"],
                "parse": lambda value: {"index": value["index"] + 10}})
        submission = await session.submit(request_id="r1", content="work")
        await asyncio.wait_for(entered.wait(), 1)
        self.assertEqual(self._receipts(session), [])
        self.assertEqual(len(accesses), 2)
        self.assertEqual(executed, [{"index": 10}])
        release.set()
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertEqual(executed, [{"index": 10}, {"index": 14}])
        self.assertEqual([access["tool"]["arguments"] for access in accesses],
                         [{"index": 10}, {"index": 12}, {"index": 14}])
        self.assertTrue(all(access["sources"] == ["notes"] for access in accesses))
        self.assertEqual([item["callId"] for item in self._receipts(session)],
                         [f"call_{index}" for index in range(5)])
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["succeeded", "failed", "not-executed", "not-executed",
                          "succeeded"])
        self.assertEqual([calls[index]["error"]["code"] for index in (1, 2, 3)],
                         ["invalid-arguments", "forbidden", "tool-not-allowed"])

    async def test_unknown_authorization_prevents_its_whole_group(self):
        executed = []
        authorized = []

        def authorize(access):
            if access["action"] == "execute" and "tool" in access:
                index = access["tool"]["arguments"]["index"]
                authorized.append(index)
                if index == 3:
                    return False
                if index == 5:
                    self.assertEqual(len(self._receipts(session)), 3)
                    return None
            return True

        protocol = ScriptProtocol([tool_result(*[
            ("work", json.dumps({"index": index}) if index != 4 else
             '{"index":"invalid"}') for index in range(8)])])
        session = self._create(
            protocol, lambda context: executed.append(context["arguments"]["index"]),
            kind="interactive", limits={"maxConcurrentTools": 3}, authorize=authorize)
        submission = await session.submit(request_id="r1", content="work")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(executed, [0, 1, 2])
        self.assertEqual(authorized, [0, 1, 2, 3, 5])
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["succeeded"] * 3 + ["not-executed", "failed"] +
                         ["not-executed"] * 3)
        self.assertEqual([call["error"]["code"] for call in calls[3:]],
                         ["forbidden", "invalid-arguments"] +
                         ["authorization-unavailable"] * 3)
        self.assertEqual([item["callId"] for item in self._receipts(session)],
                         [f"call_{index}" for index in range(8)])
        self.assertEqual(protocol.calls, 1)

    async def test_unknown_authorization_also_withholds_previously_ready_peers(self):
        executed = []
        authorized = []

        def authorize(access):
            if access["action"] == "execute" and "tool" in access:
                index = access["tool"]["arguments"]["index"]
                authorized.append(index)
                return None if index == 3 else True
            return True

        protocol = ScriptProtocol([ordinary_calls(5)])
        session = self._create(
            protocol, lambda context: executed.append(context["arguments"]["index"]),
            kind="interactive", limits={"maxConcurrentTools": 2}, authorize=authorize)
        submission = await session.submit(request_id="r1", content="work")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(executed, [0, 1])
        self.assertEqual(authorized, [0, 1, 2, 3])
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["succeeded", "succeeded"] + ["not-executed"] * 3)
        self.assertEqual(calls[2]["prepared"], {"index": 2})
        self.assertIs(calls[2]["dispatchStarted"], False)
        self.assertEqual([item["callId"] for item in self._receipts(session)],
                         [f"call_{index}" for index in range(5)])

    @staticmethod
    def _cancel_from_callback(session):
        # Drive the public cancel through its synchronous stop commit. Closing
        # this reentrant coroutine leaves driver joining to the outer owner.
        cancellation = session.cancel()
        try:
            cancellation.send(None)
        except StopIteration:
            pass
        finally:
            cancellation.close()

    async def test_reentrant_cancel_during_authorization_wins_over_unknown(self):
        executed = []

        def authorize(access):
            if access["action"] == "execute" and "tool" in access:
                if access["tool"]["arguments"]["index"] == 1:
                    self._cancel_from_callback(session)
                    return None
            return True

        protocol = ScriptProtocol([ordinary_calls(5)])
        session = self._create(
            protocol, lambda context: executed.append(context),
            kind="interactive", limits={"maxConcurrentTools": 2}, authorize=authorize)
        submission = await session.submit(request_id="r1", content="work")
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertEqual(executed, [])
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls], ["not-executed"] * 5)
        self.assertEqual([call["error"]["code"] for call in calls], ["cancelled"] * 5)
        self.assertEqual(len(self._receipts(session)), 5)
        self.assertEqual(protocol.calls, 1)

    async def test_sync_first_execute_cancel_prevents_second_execute(self):
        executed = []

        def execute(context):
            executed.append(context["arguments"]["index"])
            self._cancel_from_callback(session)
            return {"late": True}

        protocol = ScriptProtocol([ordinary_calls(5)])
        session = self._create(protocol, execute, kind="interactive",
                               limits={"maxConcurrentTools": 2})
        submission = await session.submit(request_id="r1", content="work")
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertEqual(executed, [0])
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["failed"] * 2 + ["not-executed"] * 3)
        self.assertEqual([call["error"]["code"] for call in calls], ["cancelled"] * 5)
        self.assertEqual(len(self._receipts(session)), 5)

    async def test_error_in_one_wait_preserves_other_group_results(self):
        held = HeldTools(3)

        def result(index):
            if index == 0:
                raise ValueError("external failure")
            return {"index": index}

        held.result = result
        protocol = ScriptProtocol([ordinary_calls(3), text_result("done")])
        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 2})
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        held.release[0].set()
        await asyncio.wait_for(held.finished[0].wait(), 1)
        self.assertFalse(held.started[2].is_set())
        self.assertEqual(self._receipts(session), [])
        held.release[1].set()
        await self._started(held, 2)
        held.release[2].set()
        self.assertEqual((await submission.wait())["status"], "completed")
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["failed", "succeeded", "succeeded"])
        self.assertEqual(calls[0]["error"]["code"], "tool-failed")
        self.assertEqual(calls[1]["evidence"]["value"], {"index": 1})
        self.assertEqual(protocol.calls, 2)

    async def test_read_artifact_is_a_serial_barrier(self):
        import hashlib

        held = HeldTools(4)
        blob = {"blob": "x" * 9000}
        held.result = lambda index: blob if index == 0 else {"index": index}
        data = json.dumps(blob, separators=(",", ":")).encode()
        reference = hashlib.sha256(data).hexdigest()
        barriers = []

        def authorize(access):
            if access.get("tool", {}).get("name") == "read_artifact" and not barriers:
                barriers.append(len(self._receipts(session)))
                self.assertEqual(held.order, [0, 1])
                self.assertEqual(held.active, 0)
            return True

        protocol = ScriptProtocol([tool_result(
            ("work", '{"index":0}'), ("work", '{"index":1}'),
            ("read_artifact", json.dumps({"artifactRef": reference,
                                          "offset": 0, "limit": 4})),
            ("work", '{"index":2}'), ("work", '{"index":3}')),
            text_result("done")])
        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 2}, authorize=authorize)
        counts = []
        held.on_start = lambda index: counts.append((index, len(self._receipts(session))))
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        held.release[1].set()
        await asyncio.wait_for(held.finished[1].wait(), 1)
        self.assertEqual(barriers, [])
        held.release[0].set()
        await self._started(held, 2, 3)
        self.assertTrue(barriers)
        self.assertEqual(barriers[0], 2)
        self.assertEqual(counts[2:], [(2, 3), (3, 3)])
        held.release[2].set()
        held.release[3].set()
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertEqual([item["callId"] for item in self._receipts(session)],
                         [f"call_{index}" for index in range(5)])

    async def test_conversation_system_calls_are_individual_barriers(self):
        held = HeldTools(4)
        gate = asyncio.Event()
        parent = Lane([tool_result(
            ("work", '{"index":0}'), ("work", '{"index":1}'),
            ("conversation_create", '{"key":"child","target":"probe"}'),
            ("conversation_observe", '{"wait":true}'),
            ("work", '{"index":2}'), ("work", '{"index":3}')),
            text_result("done")])
        child = Lane([(gate, tool_result(("end", '{"answer":"child done"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        observe_started = asyncio.Event()
        system_accesses = []

        def authorize(access):
            if access["action"] == "execute" and access.get("tool", {}).get(
                    "name", "").startswith("conversation_"):
                self.assertEqual(held.order, [0, 1])
                self.assertEqual(held.active, 0)
                system_accesses.append(access["tool"])
                if access["tool"]["name"] == "conversation_observe":
                    observe_started.set()
            return True

        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 2},
                               delegation=DELEGATION, authorize=authorize)
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        held.release[0].set()
        held.release[1].set()
        await asyncio.wait_for(observe_started.wait(), 1)
        # The authorize hook is synchronous; control returns after open_running
        # and observe's repeated admission have both finished and suspended.
        self.assertEqual(held.order, [0, 1])
        observe = next(call for call in self._latest(session, "call:").values()
                       if call["name"] == "conversation_observe")
        self.assertIs(observe["dispatchStarted"], True)
        self.assertEqual(observe["prepared"], {"wait": True})
        self.assertEqual(system_accesses, [
            {"name": "conversation_create",
             "arguments": '{"key":"child","target":"probe"}'},
            {"name": "conversation_observe", "arguments": '{"wait":true}'}])
        gate.set()
        await self._started(held, 2, 3)
        main_id = session.conversation["conversationId"]
        main_receipts = [item for key, item in self._latest(session, "message:").items()
                         if key.startswith("message:" + main_id + ":")
                         and item.get("role") == "tool"]
        self.assertEqual([item["callId"] for item in main_receipts],
                         ["call_0", "call_1", "call_2", "call_3"])
        held.release[2].set()
        held.release[3].set()
        self.assertEqual((await submission.wait())["status"], "completed")

    async def test_mixed_end_and_full_batch_quota_reject_before_dispatch(self):
        cases = [
            (tool_result(("work", '{"index":0}'), ("end", '{}')),
             {"maxConcurrentTools": 2}, "tool-not-allowed", "completed"),
            (ordinary_calls(5), {"maxConcurrentTools": 2, "maxToolCalls": 4},
             "tool-limit", "failed"),
        ]
        for result, limits, code, status in cases:
            with self.subTest(code=code):
                executed = []
                protocol = ScriptProtocol([result, text_result("done")])
                session = self._create(protocol, lambda context: executed.append(context),
                                       kind="interactive", limits=limits)
                submission = await session.submit(request_id="r1", content="work")
                self.assertEqual((await submission.wait())["status"], status)
                if code == "tool-limit":
                    self.assertEqual(executed, [])
                    self.assertEqual(self._receipts(session), [])
                    self.assertEqual(self._latest(session, "call:"), {})
                    self.assertEqual(protocol.calls, 1)
                else:
                    self.assertEqual(len(executed), 1)
                    calls = {call["name"]: call
                             for call in self._latest(session, "call:").values()}
                    self.assertEqual(calls["work"]["status"], "succeeded")
                    self.assertEqual(calls["end"]["error"]["code"], code)
                await self.server.close()
                self.server = None

    async def test_real_journal_rejects_dispatch_group_before_external_actions(self):
        executed = []

        def prepare(value):
            if value["index"] >= 18:
                return {**value, "padding": "x" * 60_000}
            return value

        protocol = ScriptProtocol([ordinary_calls(36)])
        session = self._create(
            protocol, lambda context: executed.append(context["arguments"]["index"]),
            kind="interactive", limits={"maxConcurrentTools": 18},
            tool_options={"parse": prepare})
        submission = await session.submit(request_id="r1", content="work")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "record-too-large"})
        self.assertEqual(executed, list(range(18)))
        rows = self._rows(session)
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        self.assertTrue(all(len(line) + 1 <= journal_module.MAX_RECORD_BYTES
                            for line in path.read_bytes().splitlines()))
        self.assertFalse(any(change["value"].get("prepared", {}).get("padding")
                             for row in rows for change in row["changes"]
                             if change["id"].startswith("call:")
                             and isinstance(change["value"].get("prepared"), dict)))
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["succeeded"] * 18 + ["not-executed"] * 18)
        self.assertTrue(all(call["dispatchStarted"] is False for call in calls[18:]))
        self.assertEqual(len(self._receipts(session)), 36)
        self.assertEqual(protocol.calls, 1)

    async def test_large_arguments_keep_original_artifact_and_prepared_sources(self):
        executed = []
        authorized = []
        values = [{"index": index, "padding": "x" * 100_000} for index in range(2)]

        def authorize(access):
            if access["action"] == "execute" and "tool" in access:
                authorized.append(access)
            return True

        protocol = ScriptProtocol([tool_result(*[
            ("work", json.dumps(value)) for value in values]), text_result("done")])
        session = self._create(
            protocol, lambda context: executed.append(context["arguments"]),
            kind="interactive", limits={"maxConcurrentTools": 2},
            tool_options={"sources": ["notes"]}, authorize=authorize)
        submission = await session.submit(request_id="r1", content="work")
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertEqual(executed, values)
        self.assertEqual([access["tool"]["arguments"] for access in authorized], values)
        self.assertTrue(all(access["sources"] == ["notes"] for access in authorized))
        directory = self.data_dir / "chat" / (session.session_id + ".artifacts")
        for call, value in zip(self._latest(session, "call:").values(), values):
            marker = json.loads(call["rawArguments"])
            self.assertEqual(json.loads((directory / (marker["argumentsRef"] +
                                                      ".json")).read_text()),
                             json.dumps(value))
            self.assertEqual(json.loads((directory / (call["prepared"]["preparedRef"] +
                                                      ".json")).read_text()), value)
        self.assertNotIn("x" * 1000, (self.data_dir / "chat" /
                                     (session.session_id + ".jsonl")).read_text())

    async def test_cancel_cancels_all_waits_and_rejects_late_results(self):
        held = HeldTools(5)
        held.swallow_cancel = True
        protocol = ScriptProtocol([ordinary_calls(5), text_result("never")])
        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 2})
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        self.assertEqual(await asyncio.wait_for(session.cancel(), 1),
                         {"status": "cancelled"})
        for index in (0, 1):
            await asyncio.wait_for(held.cancelled[index].wait(), 1)
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["failed"] * 2 + ["not-executed"] * 3)
        self.assertEqual([call["error"]["code"] for call in calls], ["cancelled"] * 5)
        before = self._rows(session)
        held.release[0].set()
        held.release[1].set()
        await asyncio.wait_for(asyncio.gather(*held.tasks), 1)
        self.assertEqual(self._rows(session), before)
        self.assertEqual(held.order, [0, 1])
        self.assertEqual(protocol.calls, 1)

    async def test_close_is_bounded_and_late_workers_cannot_write(self):
        held = HeldTools(5)
        held.swallow_cancel = True
        protocol = ScriptProtocol([ordinary_calls(5)])
        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 2})
        await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        await asyncio.wait_for(self.server.close(), 1)
        self.server = None
        for index in (0, 1):
            await asyncio.wait_for(held.cancelled[index].wait(), 1)
        before = self._rows(session)
        held.release[0].set()
        held.release[1].set()
        await asyncio.wait_for(asyncio.gather(*held.tasks), 1)
        self.assertEqual(self._rows(session), before)
        self.assertEqual(held.order, [0, 1])
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls], ["running"] * 5)
        self.assertEqual([call["dispatchStarted"] for call in calls],
                         [True, True, False, False, False])
        self.assertEqual(protocol.calls, 1)

    async def test_deadline_during_group_wait_stops_later_groups(self):
        # 进入 execute 之后到期。60s 期限挂在注入时钟上，不靠 80ms 墙钟。
        previous = time_util.clock()
        clock = DeadlineClock()
        time_util.use_clock(clock)
        try:
            held = HeldTools(5)
            protocol = ScriptProtocol([ordinary_calls(5)])
            with bind_deadline_clock(clock):
                session = self._create(
                    protocol, held.execute, kind="interactive",
                    limits={"maxConcurrentTools": 2, "timeoutMs": 60_000})
                submission = await session.submit(request_id="r1", content="work")
                for index in (0, 1):
                    await asyncio.wait_for(held.started[index].wait(), 10)
                original = session._journal.records["input:r1"]["deadlineAt"]
                clock.advance(120_000)
                self.assertEqual(await asyncio.wait_for(submission.wait(), 10),
                                 {"status": "failed", "code": "deadline"})
                for index in (0, 1):
                    await asyncio.wait_for(held.cancelled[index].wait(), 10)
                calls = list(self._latest(session, "call:").values())
                self.assertEqual([call["status"] for call in calls],
                                 ["failed"] * 2 + ["not-executed"] * 3)
                self.assertEqual([call["error"]["code"] for call in calls],
                                 ["deadline"] * 5)
                self.assertEqual(
                    session._journal.records["input:r1"]["deadlineAt"], original)
                self.assertEqual(held.order, [0, 1])
                self.assertEqual(protocol.calls, 1)
        finally:
            time_util.use_clock(previous)

    async def test_expired_original_deadline_after_authorize_starts_nothing(self):
        previous = time_util.clock()
        clock = FakeClock()
        time_util.use_clock(clock)
        executed = []

        def authorize(access):
            if access["action"] == "execute" and "tool" in access:
                if access["tool"]["arguments"]["index"] == 1:
                    clock.current += timedelta(seconds=1)
            return True

        try:
            protocol = ScriptProtocol([ordinary_calls(5)])
            session = self._create(
                protocol, lambda context: executed.append(context),
                kind="interactive", limits={"maxConcurrentTools": 2, "timeoutMs": 100},
                authorize=authorize)
            submission = await session.submit(request_id="r1", content="work")
            self.assertEqual(await submission.wait(),
                             {"status": "failed", "code": "deadline"})
            self.assertEqual(executed, [])
            self.assertTrue(all(call["dispatchStarted"] is False for call in
                                self._latest(session, "call:").values()))
        finally:
            time_util.use_clock(previous)

    async def test_stop_in_projection_preserves_terminals_and_blocks_later_group(self):
        executed = []

        def project(value):
            if value["index"] == 1:
                self._cancel_from_callback(session)
            return json.dumps(value)

        protocol = ScriptProtocol([ordinary_calls(5)])
        session = self._create(
            protocol, lambda context: (executed.append(context["arguments"]["index"])
                                       or context["arguments"]),
            kind="interactive", limits={"maxConcurrentTools": 2},
            tool_options={"to_model": project})
        submission = await session.submit(request_id="r1", content="work")
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertEqual(executed, [0, 1])
        calls = list(self._latest(session, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["succeeded", "failed"] + ["not-executed"] * 3)
        self.assertEqual([item["callId"] for item in self._receipts(session)],
                         [f"call_{index}" for index in range(5)])
        self.assertEqual(protocol.calls, 1)

    async def test_cold_open_then_recover_never_reexecutes_unsafe_or_false_observe(self):
        held = HeldTools(5)
        result = ordinary_calls(5)
        result["toolCalls"].insert(2, {"id": "observe", "name": "conversation_observe",
                                      "arguments": '{"wait":true}'})
        protocol = ScriptProtocol([result])
        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 2},
                               tool_options={"replay": "unsafe"}, delegation=DELEGATION)
        await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        await self.server.close()
        self.server = None
        before = self._rows(session)
        channel = self._channel("interactive", {"maxConcurrentTools": 10}, DELEGATION)
        tool = define_tool(name="work", description="Independent work.",
                           parameters=INDEX_SCHEMA, execute=held.execute, replay="unsafe")
        reopened_protocol = ScriptProtocol([])
        restored = self._open(reopened_protocol, channel, tool,
                              session_id=session.session_id)
        self.assertEqual(restored.channel.limits["maxConcurrentTools"], 2)
        self.assertEqual(restored.view()["status"], "running")
        restored.messages()
        self.assertEqual(self._rows(restored), before)
        self.assertEqual(held.order, [0, 1])
        self.assertEqual(reopened_protocol.calls, 0)
        self.assertTrue(restored.recover())
        replayed = await restored.submit(request_id="r1", content="work")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 1),
                         {"status": "failed", "code": "result-unknown"})
        calls = list(self._latest(restored, "call:").values())
        self.assertEqual([call["status"] for call in calls],
                         ["failed"] * 2 + ["not-executed"] * 4)
        self.assertEqual([call["error"]["code"] for call in calls],
                         ["result-unknown"] * 6)
        self.assertEqual(len(self._receipts(restored)), 6)
        self.assertEqual(held.order, [0, 1])
        self.assertEqual(reopened_protocol.calls, 0)
        self.assertFalse(restored.recover())

    async def _recover_immediate_observe_prefix(self, raw):
        protocol = ScriptProtocol([tool_result(("conversation_observe", raw)),
                                   text_result("done")])
        session = self._create(protocol, lambda _context: None, kind="interactive",
                               limits={"maxConcurrentTools": 2}, delegation=DELEGATION)
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        prefixes = []
        append = session._journal.append

        def capture(changes):
            seq = append(changes)
            calls = [value for key, value in session._journal.records.items()
                     if key.startswith("call:") and value["name"] == "conversation_observe"]
            if calls and calls[0]["status"] == "running":
                prefixes.append((path.read_bytes(), dict(calls[0])))
            return seq

        # Capture only real fsynced public-entry commits, then reopen their
        # last prefix before the immediate observe receipt as a crash image.
        with mock.patch.object(session._journal, "append", side_effect=capture):
            submitted = await session.submit(request_id="r1", content="observe")
            self.assertEqual(await submitted.wait(),
                             {"status": "completed", "output": "done"})
        await self.server.close()
        self.server = None
        self.assertTrue(prefixes)
        prefix, original = prefixes[-1]
        path.write_bytes(prefix)
        reopened_protocol = ScriptProtocol([])
        restored = self._open(
            reopened_protocol, self._channel("interactive", {"maxConcurrentTools": 2},
                                             DELEGATION),
            define_tool(name="work", description="Work.", parameters=INDEX_SCHEMA,
                        execute=lambda _context: self.fail("no tool may execute")),
            session_id=session.session_id)
        restored.messages()
        self.assertEqual(reopened_protocol.calls, 0)
        self.assertEqual(path.read_bytes(), prefix)
        self.assertTrue(restored.recover())
        replayed = await restored.submit(request_id="r1", content="observe")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 0.5),
                         {"status": "failed", "code": "result-unknown"})
        recovered = self._latest(restored, "call:")["call:" + original["callRef"]]
        self.assertIs(original["dispatchStarted"], False)
        self.assertEqual((recovered["status"], recovered["error"]["code"]),
                         ("not-executed", "result-unknown"))
        self.assertEqual([item["callRef"] for item in self._receipts(restored)],
                         [original["callRef"]])
        self.assertEqual(reopened_protocol.calls, 0)

    async def test_observe_false_prefix_does_not_resume_a_wait(self):
        await self._recover_immediate_observe_prefix('{"wait":false}')

    async def test_observe_omitted_wait_prefix_does_not_resume_a_wait(self):
        await self._recover_immediate_observe_prefix('{}')

    async def test_observe_true_without_targets_prefix_does_not_resume_a_wait(self):
        await self._recover_immediate_observe_prefix('{"wait":true}')

    async def test_admitted_observe_retains_prepared_and_resumes_after_restart(self):
        gate = asyncio.Event()
        parent = Lane([create_call("child"), observe_child()])
        child = Lane([(gate, tool_result(("end", '{"answer":"never"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        wait_admission = asyncio.Event()

        def authorize(access):
            if access["action"] == "execute" and access.get("tool", {}).get(
                    "name") == "conversation_observe":
                wait_admission.set()
            return True

        session = self._create(protocol, lambda _context: None, kind="interactive",
                               limits={"maxConcurrentTools": 2},
                               delegation=DELEGATION, authorize=authorize)
        await session.submit(request_id="r1", content="work")
        await asyncio.wait_for(wait_admission.wait(), 1)
        original = next(call for call in self._latest(session, "call:").values()
                        if call["name"] == "conversation_observe")
        self.assertIs(original["dispatchStarted"], True)
        self.assertIsInstance(original["prepared"], dict)
        self.assertTrue(original["prepared"]["wait"])
        await self.server.close()
        self.server = None
        resumed_parent = Lane([text_result("resumed")])
        resumed_child = Lane([])
        resumed_protocol = RouterProtocol({PARENT_MARKER: resumed_parent,
                                           CHILD_MARKER: resumed_child})
        restored = self._open(
            resumed_protocol, self._channel("interactive", {"maxConcurrentTools": 2},
                                            DELEGATION),
            define_tool(name="work", description="Work.", parameters=INDEX_SCHEMA,
                        execute=lambda _context: None), session_id=session.session_id)
        self.assertEqual(resumed_protocol.calls, 0)
        self.assertTrue(restored.recover())
        replayed = await restored.submit(request_id="r1", content="work")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 1),
                         {"status": "completed", "output": "resumed"})
        observed = next(call for call in self._latest(restored, "call:").values()
                        if call["name"] == "conversation_observe")
        self.assertEqual(observed["prepared"], original["prepared"])
        self.assertEqual(observed["status"], "succeeded")
        self.assertEqual(resumed_child.streams, 0)
        self.assertEqual(resumed_parent.streams, 1)

    async def _recovered_observe_tail(self, *, cancel_after_recover=False):
        gate = asyncio.Event()
        wait_admission = asyncio.Event()
        executed = []
        batch = tool_result(("work", '{"index":0}'),
                            ("conversation_observe", '{"wait":true}'),
                            ("work", '{"index":1}'))
        parent = Lane([create_call("child"), batch])
        child = Lane([(gate, tool_result(("end", '{"answer":"never"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})

        def authorize(access):
            if access["action"] == "execute" and access.get("tool", {}).get(
                    "name") == "conversation_observe":
                wait_admission.set()
            return True

        def execute(context):
            executed.append(context["arguments"]["index"])
            return context["arguments"]

        session = self._create(protocol, execute, kind="interactive",
                               limits={"maxConcurrentTools": 2},
                               tool_options={"replay": "unsafe"},
                               delegation=DELEGATION, authorize=authorize)
        await session.submit(request_id="r1", content="work")
        await asyncio.wait_for(wait_admission.wait(), 1)
        declaration = next(message for message in self._latest(session, "message:").values()
                           if len(message.get("toolCalls", [])) == 3)
        refs = [call["callRef"] for call in declaration["toolCalls"]]
        before_calls = self._latest(session, "call:")
        self.assertEqual(executed, [0])
        self.assertEqual([before_calls["call:" + ref]["status"] for ref in refs],
                         ["succeeded", "running", "running"])
        self.assertIs(before_calls["call:" + refs[1]]["dispatchStarted"], True)
        self.assertIs(before_calls["call:" + refs[2]]["dispatchStarted"], False)
        await self.server.close()
        self.server = None
        before = self._rows(session)
        resumed_protocol = RouterProtocol({PARENT_MARKER: Lane([text_result("resumed")]),
                                           CHILD_MARKER: Lane([])})
        restored = self._open(
            resumed_protocol, self._channel("interactive", {"maxConcurrentTools": 2},
                                            DELEGATION),
            define_tool(name="work", description="Work.", parameters=INDEX_SCHEMA,
                        execute=execute, replay="unsafe"), session_id=session.session_id)
        restored.messages()
        self.assertEqual(resumed_protocol.calls, 0)
        self.assertEqual(executed, [0])
        self.assertEqual(self._rows(restored), before)
        self.assertTrue(restored.recover())
        if cancel_after_recover:
            self.assertEqual(await restored.cancel(), {"status": "cancelled"})
            replayed = await restored.submit(request_id="r1", content="work")
            self.assertEqual(await replayed.wait(), {"status": "cancelled"})
            calls = self._latest(restored, "call:")
            self.assertEqual([calls["call:" + ref]["status"] for ref in refs],
                             ["succeeded", "failed", "not-executed"])
            self.assertEqual([calls["call:" + ref]["error"]["code"] for ref in refs[1:]],
                             ["cancelled", "cancelled"])
            self.assertEqual([message["callRef"] for message in self._receipts(restored)
                              if message["callRef"] in refs], refs)
            self.assertEqual(executed, [0])
            self.assertEqual(resumed_protocol.calls, 0)
            return
        replayed = await restored.submit(request_id="r1", content="work")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 1),
                         {"status": "completed", "output": "resumed"})
        payload = resumed_protocol.requests[0]["payload"]["messages"]
        original = next(message for message in payload
                        if [call["callRef"] for call in message.get("toolCalls", [])] == refs)
        paired = [message["callRef"] for message in payload
                  if message["role"] == "tool" and message["callRef"] in refs]
        self.assertEqual(paired, [call["callRef"] for call in original["toolCalls"]])
        calls = self._latest(restored, "call:")
        self.assertEqual([calls["call:" + ref]["status"] for ref in refs],
                         ["succeeded", "succeeded", "not-executed"])
        self.assertEqual(calls["call:" + refs[2]]["error"]["code"], "result-unknown")
        self.assertEqual(calls["call:" + refs[0]], before_calls["call:" + refs[0]])
        self.assertEqual(executed, [0])
        self.assertEqual(resumed_protocol.calls, 1)

    async def test_recovered_observe_pairs_original_batch_tail_before_next_model(self):
        await self._recovered_observe_tail()

    async def test_cancel_before_recovered_wait_keeps_original_tail_stop_receipts(self):
        await self._recovered_observe_tail(cancel_after_recover=True)

    async def test_recovered_child_observe_pairs_its_own_batch_tail(self):
        gate = asyncio.Event()
        wait_admission = asyncio.Event()
        executed = []
        batch = tool_result(("work", '{"index":0}'),
                            ("conversation_observe", '{"wait":true}'),
                            ("work", '{"index":1}'))
        delegation = {**DELEGATION, "targets": {"probe": {
            **DELEGATION["targets"]["probe"], "tools": ["work"]}}}
        parent = Lane([create_call("child"), observe_child()])
        child = Lane([create_call("grandchild"), batch,
                      (gate, tool_result(("end", '{"answer":"never"}')))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})

        def authorize(access):
            if access["action"] == "execute" and access.get("tool") == {
                    "name": "conversation_observe", "arguments": '{"wait":true}'}:
                wait_admission.set()
            return True

        def execute(context):
            executed.append(context["arguments"]["index"])
            return context["arguments"]

        session = self._create(protocol, execute, kind="interactive",
                               limits={"maxConcurrentTools": 2},
                               tool_options={"replay": "unsafe"},
                               delegation=delegation, authorize=authorize)
        await session.submit(request_id="r1", content="work")
        await asyncio.wait_for(wait_admission.wait(), 1)
        declaration = next(message for message in self._latest(session, "message:").values()
                           if len(message.get("toolCalls", [])) == 3)
        refs = [call["callRef"] for call in declaration["toolCalls"]]
        self.assertEqual(executed, [0])
        await self.server.close()
        self.server = None
        before = self._rows(session)
        resumed_protocol = RouterProtocol({
            PARENT_MARKER: Lane([text_result("resumed")]),
            CHILD_MARKER: Lane([tool_result(("end", '{"answer":"child resumed"}'))])})
        restored = self._open(
            resumed_protocol, self._channel("interactive", {"maxConcurrentTools": 2},
                                            delegation),
            define_tool(name="work", description="Work.", parameters=INDEX_SCHEMA,
                        execute=execute, replay="unsafe"), session_id=session.session_id)
        self.assertEqual(resumed_protocol.calls, 0)
        self.assertEqual(executed, [0])
        self.assertEqual(self._rows(restored), before)
        self.assertTrue(restored.recover())
        replayed = await restored.submit(request_id="r1", content="work")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 1),
                         {"status": "completed", "output": "resumed"})
        payload = next(request["payload"]["messages"]
                       for request in resumed_protocol.requests
                       if CHILD_MARKER in request["payload"]["messages"][0]["content"])
        original = next(message for message in payload
                        if [call["callRef"] for call in message.get("toolCalls", [])] == refs)
        self.assertEqual([message["callRef"] for message in payload
                          if message["role"] == "tool" and message["callRef"] in refs],
                         [call["callRef"] for call in original["toolCalls"]])
        calls = self._latest(restored, "call:")
        self.assertEqual([calls["call:" + ref]["status"] for ref in refs],
                         ["succeeded", "succeeded", "not-executed"])
        self.assertEqual(calls["call:" + refs[2]]["error"]["code"], "result-unknown")
        self.assertEqual(calls["call:" + refs[2]]["turnId"], declaration["turnId"])
        self.assertEqual(executed, [0])
        self.assertEqual(resumed_protocol.calls, 2)

    async def test_unknown_conversation_prefix_occupies_an_ordinary_group_slot(self):
        held = HeldTools(3)
        protocol = ScriptProtocol([tool_result(
            ("work", '{"index":0}'), ("conversation_unknown", '{}'),
            ("work", '{"index":1}'), ("work", '{"index":2}')),
            text_result("done")])
        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 3})
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        self.assertEqual(held.peak, 2)
        self.assertFalse(held.started[2].is_set())
        held.release[1].set()
        await asyncio.wait_for(held.finished[1].wait(), 1)
        self.assertEqual(self._receipts(session), [])
        held.release[0].set()
        await self._started(held, 2)
        self.assertEqual(len(self._receipts(session)), 3)
        held.release[2].set()
        self.assertEqual((await submission.wait())["status"], "completed")
        calls = list(self._latest(session, "call:").values())
        self.assertEqual(calls[1]["status"], "not-executed")
        self.assertEqual(calls[1]["error"]["code"], "tool-not-allowed")
        self.assertEqual([item["callId"] for item in self._receipts(session)],
                         [f"call_{index}" for index in range(4)])

    async def test_cooperative_workers_finish_async_finally_after_cancel(self):
        held = HeldTools(3)
        cleaned = [asyncio.Event() for _ in range(2)]

        async def execute(context):
            index = context["arguments"]["index"]
            try:
                return await held.execute(context)
            finally:
                await asyncio.sleep(0)
                cleaned[index].set()

        protocol = ScriptProtocol([ordinary_calls(3)])
        session = self._create(protocol, execute, kind="interactive",
                               limits={"maxConcurrentTools": 2})
        submission = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        await asyncio.wait_for(session.cancel(), 1)
        for event in cleaned:
            await asyncio.wait_for(event.wait(), 1)
        self.assertTrue(all(task.done() and task.cancelled() for task in held.tasks))
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertEqual(held.order, [0, 1])

    async def test_original_deadline_is_rechecked_between_sync_executes(self):
        previous = time_util.clock()
        clock = FakeClock()
        time_util.use_clock(clock)
        executed = []

        def execute(context):
            executed.append(context["arguments"]["index"])
            clock.current += timedelta(seconds=1)
            return context["arguments"]

        try:
            protocol = ScriptProtocol([ordinary_calls(3)])
            session = self._create(
                protocol, execute, kind="interactive",
                limits={"maxConcurrentTools": 2, "timeoutMs": 100})
            submission = await session.submit(request_id="r1", content="work")
            self.assertEqual(await submission.wait(),
                             {"status": "failed", "code": "deadline"})
            self.assertEqual(executed, [0])
            calls = list(self._latest(session, "call:").values())
            self.assertEqual([call["status"] for call in calls],
                             ["failed", "failed", "not-executed"])
        finally:
            time_util.use_clock(previous)
