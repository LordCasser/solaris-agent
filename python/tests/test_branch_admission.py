"""S3 ordinary branch admission through the real Session API (three cases)."""

import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.util import time as time_util

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_interactive import GatedProtocol


class BranchAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-admission-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def create(self, protocol, *, channels=None, channel="chat",
               session_id=None, authorize=None):
        channels = channels or [define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat.")]
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=[PROVIDER],
            protocol=protocol,
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server.create_session(
            channel=channel, session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def path(self, session):
        return (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))

    async def rejected(self, session, protocol, code, status, **input_):
        before = (session._journal.seq, self.path(session).read_bytes(),
                  tuple(session._inputs), tuple(session._submissions),
                  session._active, protocol.calls)
        with self.assertRaises(ServiceError) as raised:
            await session.submit(**input_)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         (code, status))
        self.assertEqual(
            (session._journal.seq, self.path(session).read_bytes(),
             tuple(session._inputs), tuple(session._submissions),
             session._active, protocol.calls), before)

    async def test_stale_branch_and_invalid_inputs_leave_no_admission(self):
        protocol = FakeProtocol(text="A result")
        read = [True]
        session = self.create(
            protocol, authorize=lambda access: (
                read[0] if access["action"] == "read" else True))
        branch_a = session._journal.records["current"]["branchId"]
        original = await session.submit(request_id="A1", content="A input")
        result = await original.wait()
        self.assertEqual(result, {"status": "completed", "output": "A result"})
        point = session.safe_points()["items"][-1]
        fork = session.rewind(
            operation_id="fork", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))
        branch_b = fork["branch"]["branchId"]
        self.assertNotEqual(branch_a, branch_b)
        await self.rejected(
            session, protocol, "stale-branch", 409, request_id="stale",
            content="new input", branch_id=branch_a)
        for branch_id in ("", False, 7, [], {}):
            await self.rejected(
                session, protocol, "invalid-branch-id", 400,
                request_id="invalid-branch", content="new input",
                branch_id=branch_id)
        await self.rejected(
            session, protocol, "invalid-input", 400, request_id="bad-content",
            content=None, branch_id=branch_b)
        before = self.path(session).read_bytes()
        for branch_id in (branch_a, branch_b, [], ""):
            retry = await session.submit(
                request_id="A1", content=None, branch_id=branch_id)
            self.assertIs(retry, original)
            self.assertEqual(await retry.wait(), result)
        self.assertEqual(self.path(session).read_bytes(), before)
        for decision, code, status in (
                (False, "forbidden", 403),
                (None, "authorization-unavailable", 503)):
            read[0] = decision
            await self.rejected(
                session, protocol, code, status, request_id="A1",
                content=None, branch_id=branch_a)
        read[0] = True
        self.assertIs(await session.submit(
            request_id="A1", content=None, branch_id=[]), original)
        self.assertEqual(await original.wait(), result)
        self.assertEqual(self.path(session).read_bytes(), before)
        self.assertEqual(protocol.calls, 1)

    async def test_workflow_initial_reentry_consumes_root_slot_once(self):
        parsed = []
        nested = []
        duplicate = []
        session = None

        def initial(content):
            parsed.append(content)
            if content == "outer":
                coroutine = session.submit(request_id="inner", content="nested")
                with self.assertRaises(StopIteration) as raised:
                    coroutine.send(None)
                nested.append(raised.exception.value)
                retry = session.submit(request_id="inner", content=None)
                with self.assertRaises(StopIteration) as repeated:
                    retry.send(None)
                duplicate.append(repeated.exception.value)
            return {"input": content}

        def advance(_checkpoint, ctx):
            ctx.finish({"done": True})

        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {
                "ask": {"model": "prov/text", "instructions": "Ask."}}},
            initial=initial, advance=advance)
        session = self.create(FakeProtocol(), channels=[channel], channel="flow")
        nodes_before = {key for key in session._journal.records
                        if key.startswith("node:")}

        try:
            await session.submit(request_id="outer", content="outer")
        except ServiceError as raised:
            self.assertEqual((raised.code, raised.status), ("input-limit", 409))
        else:
            self.fail("outer was accepted: inputs="
                      f"{set(session._inputs)}, submissions="
                      f"{set(session._submissions)}")
        self.assertEqual(parsed, ["outer", "nested"])
        self.assertEqual(len(nested), 1)
        inner = nested[0]
        self.assertEqual(duplicate, [inner])
        self.assertIs(session._submissions["inner"], inner)
        self.assertEqual(set(session._submissions), {"inner"})
        self.assertEqual(set(session._inputs), {"inner"})
        self.assertEqual(session._journal.records["input:inner"]["content"],
                         "nested")
        self.assertNotIn("input:outer", session._journal.records)
        nodes_after = {key for key in session._journal.records
                       if key.startswith("node:")}
        self.assertEqual(len(nodes_after - nodes_before), 1)

        self.assertEqual(await inner.wait(),
                         {"status": "completed", "output": {"done": True}})
        self.assertEqual(set(session._submissions), {"inner"})
        self.assertEqual(set(session._inputs), {"inner"})

    async def test_accepted_and_queued_keep_branch_and_cold_old_id_result(self):
        protocol = GatedProtocol(["A result", "B result", "queued result"])
        protocol.release.set()
        session = self.create(protocol)
        branch_a = session._journal.records["current"]["branchId"]
        original = await session.submit(request_id="A1", content="A input")
        original_result = await original.wait()
        point = session.safe_points()["items"][-1]
        fork = session.rewind(
            operation_id="fork", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))
        branch_b = fork["branch"]["branchId"]
        protocol.release.clear()
        protocol.started.clear()
        active = await session.submit(
            request_id="B1", content="B input", branch_id=branch_b)
        await asyncio.wait_for(protocol.started.wait(), 1)
        queued = await session.submit(
            request_id="B2", content="queued input", branch_id=branch_b)
        self.assertEqual(session._journal.records["input:B1"]["branchId"],
                         branch_b)
        self.assertEqual(session._journal.records["input:B2"]["branchId"],
                         branch_b)
        self.assertEqual(session._journal.records["input:B2"]["status"], "queued")
        protocol.release.set()
        self.assertEqual(await active.wait(),
                         {"status": "completed", "output": "B result"})
        self.assertEqual(await queued.wait(),
                         {"status": "completed", "output": "queued result"})
        changes = [change for line in self.path(session).read_text().splitlines()
                   for change in json.loads(line)["changes"]]
        queued_versions = [change["value"] for change in changes
                           if change["id"] == "input:B2"]
        self.assertEqual([value["status"] for value in queued_versions],
                         ["queued", "accepted"])
        self.assertTrue(all(value["branchId"] == branch_b
                            for value in queued_versions))
        self.assertEqual(session._journal.records["input:A1"]["branchId"],
                         branch_a)
        self.assertTrue(all("branchId" not in change["value"]
                            for change in changes
                            if change["id"].startswith("message:")))
        await self.server.close()
        self.server = None
        cold_protocol = FakeProtocol()
        restored = self.create(cold_protocol, session_id=session.session_id)
        before = (restored._journal.seq, self.path(restored).read_bytes())
        cold_original = restored._submissions["A1"]
        for branch_id in (branch_a, branch_b, [], ""):
            retry = await restored.submit(
                request_id="A1", content=None, branch_id=branch_id)
            self.assertIs(retry, cold_original)
            self.assertEqual(await retry.wait(), original_result)
        self.assertEqual(restored._journal.records["input:A1"]["branchId"],
                         branch_a)
        self.assertEqual((restored._journal.seq,
                          self.path(restored).read_bytes()), before)
        self.assertEqual(cold_protocol.calls, 0)

    async def test_interactive_submit_rechecks_captured_branch(self):
        class ReentrantClock:
            def __init__(self):
                self.current = datetime(2026, 1, 1, tzinfo=timezone.utc)
                self.callback = None

            def now(self):
                callback, self.callback = self.callback, None
                if callback is not None:
                    callback()
                return self.current

        protocol = FakeProtocol()
        session = self.create(protocol)
        clock = ReentrantClock()
        previous_clock = time_util.clock()
        try:
            time_util.use_clock(clock)
            for index, explicit in enumerate((False, True)):
                with self.subTest(explicit=explicit):
                    current = dict(session._journal.records["current"])
                    target = current["branchId"]
                    point = session.safe_points(branch=target)["items"][0]
                    path = self.path(session)
                    after_rewind = []

                    def rewind_during_now():
                        session.rewind(
                            operation_id=f"submit-now-{index}",
                            point_id=point["pointId"],
                            expected_head=current)
                        after_rewind.append((
                            session._journal.seq, path.read_bytes(),
                            dict(session._journal.records["current"]),
                            {key for key in session._journal.records
                             if key.startswith("node:")}))

                    clock.callback = rewind_during_now
                    try:
                        await session.submit(
                            request_id=f"outer-{index}", content="outer",
                            **({"branch_id": target} if explicit else {}))
                    except ServiceError as raised:
                        self.assertEqual((raised.code, raised.status),
                                         ("stale-branch", 409))
                    else:
                        self.fail("submit was accepted after its branch was "
                                  "rewound during staging")

                    self.assertEqual(len(after_rewind), 1)
                    self.assertEqual(
                        (session._journal.seq, path.read_bytes(),
                         dict(session._journal.records["current"]),
                         {key for key in session._journal.records
                          if key.startswith("node:")}),
                        after_rewind[0])
                    self.assertEqual(session._inputs, {})
                    self.assertEqual(session._submissions, {})
                    self.assertIsNone(session._active)
                    self.assertEqual(protocol.calls, 0)
        finally:
            time_util.use_clock(previous_clock)

    async def test_workflow_initial_once_and_non_timeline_modes_unchanged(self):
        parsed = []

        def initial(content):
            parsed.append(content)
            return {"input": content}

        def advance(_checkpoint, ctx):
            ctx.finish({"done": True})

        execute = {"configurations": {
            "ask": {"model": "prov/text", "instructions": "Ask."}}}
        channels = [
            define_workflow_channel(
                name="flow", version="1", execute=execute,
                initial=initial, advance=advance),
            define_generation_channel(
                name="gen", version="1", model="prov/text",
                instructions="Answer."),
            define_loop_channel(
                name="tick", version="1", interval_ms=3600000,
                execute=execute, initial=lambda content: {"input": content},
                advance=advance),
        ]
        protocol = FakeProtocol()
        session = self.create(protocol, channels=channels, channel="flow")
        branch_a = session._journal.records["current"]["branchId"]
        original = await session.submit(
            request_id="A1", content="initial input", branch_id=branch_a)
        result = await original.wait()
        self.assertEqual(result,
                         {"status": "completed", "output": {"done": True}})
        self.assertEqual(parsed, ["initial input"])
        self.assertEqual(session._journal.records["input:A1"]["branchId"],
                         branch_a)
        await self.rejected(
            session, protocol, "input-limit", 409, request_id="root-second",
            content="second input", branch_id=branch_a)
        point = session.safe_points()["items"][0]
        fork = session.rewind(
            operation_id="fork", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))
        for options in ({}, {"branch_id": fork["branch"]["branchId"]}):
            await self.rejected(
                session, protocol, "invalid-input", 400,
                request_id="fork-content", content="never parse", **options)
        retry = await session.submit(
            request_id="A1", content=None, branch_id=branch_a)
        self.assertIs(retry, original)
        self.assertEqual(await retry.wait(), result)
        self.assertEqual(parsed, ["initial input"])
        for kind in ("gen", "tick"):
            with self.subTest(kind=kind):
                other = self.server.create_session(
                    channel=kind, session_id=str(uuid4()), principal=PRINCIPAL)
                for branch_id in (branch_a, "", [], False):
                    await self.rejected(
                        other, protocol, "unsupported-capability", 400,
                        request_id="first", content="input",
                        branch_id=branch_id)
                first = await other.submit(request_id="first", content="input")
                first_result = await first.wait()
                self.assertEqual(first_result["status"], "completed")
                self.assertNotIn("branchId", other._journal.records["input:first"])
                self.assertNotIn("current", other._journal.records)
                before = self.path(other).read_bytes()
                retry = await other.submit(
                    request_id="first", content=None, branch_id=[])
                self.assertIs(retry, first)
                self.assertEqual(await retry.wait(), first_result)
                self.assertEqual(self.path(other).read_bytes(), before)
                await self.rejected(
                    other, protocol, "input-limit", 409,
                    request_id="second", content="input")
        self.assertEqual(protocol.calls, 1)
